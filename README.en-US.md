# Forwarding TCP Services Based on H2 Protocol

Some people might be confused: `Application layer forwarding Transport layer?` Why would there be such a requirement?? Haha, technology knows no bounds. In some scenarios, a server exists within an internal website, but this server lacks permission to access the external internet. Although one can apply for port access to a specific external IP+port, we often find that when accessing internal TCP services, we forgot to apply for it! At that point, we have to submit another application, wait for approval, and then open the port. This process is beyond troublesome. So I wondered: could we directly utilize the existing HTTP gateway ports to forward internal TCP services? I consulted the expert `Lao Jiu`. Since I had previously implemented HTTP internal penetration using H2 to map services from an internal network, but because that was based on some Yarp methods, I hadn't considered TCP. After deep discussions with `Lao Jiu`, I decided to verify the feasibility, and thus our `Taibai` project was born. Why call it `Taibai`? If you look at the pinyin, it translates to Taibai (太白), referring to Taibai Jinxing, implying the ability to move heaven and earth and be omnipotent! Below, we introduce the specific implementation logic. If you look closely, you'll find the implementation is actually super simple!

## Creating the Core project for shared core libraries

Create a project named `Taibai.Core`.

The following methods are classes used for operating Streams.

`DelegatingStream.cs`

```csharp
namespace Taibai.Core;

/// <summary>
/// Delegating Stream
/// </summary>
public abstract class DelegatingStream : Stream
{
    /// <summary>
    /// Gets the wrapped stream object
    /// </summary>
    protected readonly Stream Inner;

    /// <summary>
    /// Delegating Stream
    /// </summary>
    /// <param name="inner"></param>
    public DelegatingStream(Stream inner)
    {
        this.Inner = inner;
    }

    /// <inheritdoc/>
    public override bool CanRead => Inner.CanRead;

    /// <inheritdoc/>
    public override bool CanSeek => Inner.CanSeek;

    /// <inheritdoc/>
    public override bool CanWrite => Inner.CanWrite;

    /// <inheritdoc/>
    public override long Length => Inner.Length;

    /// <inheritdoc/>
    public override bool CanTimeout => Inner.CanTimeout;

    /// <inheritdoc/>
    public override int ReadTimeout
    {
        get => Inner.ReadTimeout;
        set => Inner.ReadTimeout = value;
    }

    /// <inheritdoc/>
    public override int WriteTimeout
    {
        get => Inner.WriteTimeout;
        set => Inner.WriteTimeout = value;
    }


    /// <inheritdoc/>
    public override long Position
    {
        get => Inner.Position;
        set => Inner.Position = value;
    }

    /// <inheritdoc/>
    public override void Flush()
    {
        Inner.Flush();
    }

    /// <inheritdoc/>
    public override Task FlushAsync(CancellationToken cancellationToken)
    {
        return Inner.FlushAsync(cancellationToken);
    }

    /// <inheritdoc/>
    public override int Read(byte[] buffer, int offset, int count)
    {
        return Inner.Read(buffer, offset, count);
    }

    /// <inheritdoc/>
    public override int Read(Span<byte> destination)
    {
        return Inner.Read(destination);
    }

    /// <inheritdoc/>
    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        return Inner.ReadAsync(buffer, offset, count, cancellationToken);
    }

    /// <inheritdoc/>
    public override ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
    {
        return Inner.ReadAsync(destination, cancellationToken);
    }

    /// <inheritdoc/>
    public override long Seek(long offset, SeekOrigin origin)
    {
        return Inner.Seek(offset, origin);
    }

    /// <inheritdoc/>
    public override void SetLength(long value)
    {
        Inner.SetLength(value);
    }

    /// <inheritdoc/>
    public override void Write(byte[] buffer, int offset, int count)
    {
        Inner.Write(buffer, offset, count);
    }

    /// <inheritdoc/>
    public override void Write(ReadOnlySpan<byte> source)
    {
        Inner.Write(source);
    }

    /// <inheritdoc/>
    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        return Inner.WriteAsync(buffer, offset, count, cancellationToken);
    }

    /// <inheritdoc/>
    public override ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        return Inner.WriteAsync(source, cancellationToken);
    }

    /// <inheritdoc/>
    public override IAsyncResult BeginRead(byte[] buffer, int offset, int count, AsyncCallback? callback, object? state)
    {
        return TaskToAsyncResult.Begin(ReadAsync(buffer, offset, count), callback, state);
    }

    /// <inheritdoc/>
    public override int EndRead(IAsyncResult asyncResult)
    {
        return TaskToAsyncResult.End<int>(asyncResult);
    }

    /// <inheritdoc/>
    public override IAsyncResult BeginWrite(byte[] buffer, int offset, int count, AsyncCallback? callback,
        object? state)
    {
        return TaskToAsyncResult.Begin(WriteAsync(buffer, offset, count), callback, state);
    }

    /// <inheritdoc/>
    public override void EndWrite(IAsyncResult asyncResult)
    {
        TaskToAsyncResult.End(asyncResult);
    }

    /// <inheritdoc/>
    public override int ReadByte()
    {
        return Inner.ReadByte();
    }

    /// <inheritdoc/>
    public override void WriteByte(byte value)
    {
        Inner.WriteByte(value);
    }

    /// <inheritdoc/>
    public override sealed void Close()
    {
        base.Close();
    }
}
```

`SafeWriteStream.cs`

```csharp
public class SafeWriteStream(Stream inner) : DelegatingStream(inner)
{
    private readonly SemaphoreSlim semaphoreSlim = new(1, 1);

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        try
        {
            await this.semaphoreSlim.WaitAsync(CancellationToken.None);
            await base.WriteAsync(source, cancellationToken);
            await this.FlushAsync(cancellationToken);
        }
        finally
        {
            this.semaphoreSlim.Release();
        }
    }

    public override ValueTask DisposeAsync()
    {
        this.semaphoreSlim.Dispose();
        return this.Inner.DisposeAsync();
    }

    protected override void Dispose(bool disposing)
    {
        this.semaphoreSlim.Dispose();
        this.Inner.Dispose();
    }
}
```

## Creating the Server

Create a `WebAPI` project named `Taibai.Server` that depends on the `Taibai.Core` project.

Create `ServerService.cs`. This class is used to manage internal clients. This is generally deployed on an internal server to map internal ports. However, our Demo only implements simple management and does not perform port management.

```csharp
using System.Collections.Concurrent;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Http.Timeouts;
using Taibai.Core;

namespace Taibai.Server;

public static class ServerService
{
    private static readonly ConcurrentDictionary<string, (CancellationToken, Stream)> ClusterConnections = new();

    public static async Task StartAsync(HttpContext context)
    {
        // If it's not HTTP/2, we don't handle it because we only support HTTP/2
        if (context.Request.Protocol != HttpProtocol.Http2)
        {
            return;
        }

        // Get query
        var query = context.Request.Query;

        // We strictly require the 'name' parameter
        var name = query["name"];

        if (string.IsNullOrEmpty(name))
        {
            context.Response.StatusCode = 400;
            Console.WriteLine("Name is required");
            return;
        }
        
        Console.WriteLine("Accepted connection from " + name);

        // Get HTTP/2 features
        var http2Feature = context.Features.Get<IHttpExtendedConnectFeature>();
        
        // Disable timeout
        context.Features.Get<IHttpRequestTimeoutFeature>()?.DisableTimeout();

        // Get duplex stream
        var stream = new SafeWriteStream(await http2Feature.AcceptAsync());

        // Add it to the collection so we can use it elsewhere
        CreateConnectionChannel(name, context.RequestAborted, stream);

        // Register disconnection callback
        context.RequestAborted.Register(() =>
        {
            // On cancellation, we need to remove it from the collection
            ClusterConnections.TryRemove(name, out _);
        });
        
        // Since we need to keep the connection, we wait until the client actively disconnects.
        await Task.Delay(-1, context.RequestAborted);
    }

    /// <summary>
    /// Get connection by name
    /// </summary>
    /// <param name="host"></param>
    /// <returns></returns>
    public static (CancellationToken, Stream) GetConnectionChannel(string host)
    {
        return ClusterConnections[host];
    }

    /// <summary>
    /// Register connection
    /// </summary>
    /// <param name="host"></param>
    /// <param name="cancellationToken"></param>
    /// <param name="stream"></param>
    public static void CreateConnectionChannel(string host, CancellationToken cancellationToken, Stream stream)
    {
        ClusterConnections.GetOrAdd(host,
            _ => (cancellationToken, stream));
    }
}
```

Next, create `ClientMiddleware.cs` by inheriting from `IMiddleware`. This is the middleware entered when the local client connects. In this middleware, it retrieves the `name` from the query to find the specified Stream, then copies the client's Stream and the retrieved server's Stream. Here, they write the read data into each other's streams, achieving duplex communication.

```csharp
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Http.Timeouts;
using Taibai.Core;

namespace Taibai.Server;

public class ClientMiddleware : IMiddleware
{
    public async Task InvokeAsync(HttpContext context, RequestDelegate next)
    {
        
        // If it's not HTTP/2, we don't handle it because we only support HTTP/2
        if (context.Request.Protocol != HttpProtocol.Http2)
        {
            return;
        }

        var name = context.Request.Query["name"];

        if (string.IsNullOrEmpty(name))
        {
            context.Response.StatusCode = 400;
            Console.WriteLine("Name is required");
            return;
        }
        
        Console.WriteLine("Accepted connection from " + name);

        var http2Feature = context.Features.Get<IHttpExtendedConnectFeature>();
        context.Features.Get<IHttpRequestTimeoutFeature>()?.DisableTimeout();

        // Get duplex stream
        var stream = new SafeWriteStream(await http2Feature.AcceptAsync());

        // Find the specific server connection via name, then forward.
        var (cancellationToken, reader) = ServerService.GetConnectionChannel(name);

        try
        {
            // Register disconnection callback
            cancellationToken.Register(() =>
            {
                Console.WriteLine("Disconnecting");
                stream.Close();
            });

            // Get the client stream and wrap it in SafeWriteStream for forwarding
            var socketStream = new SafeWriteStream(reader);

            // Write read data into the opposing stream to achieve duplex communication. Simple and performs well.
            await Task.WhenAll(
                stream.CopyToAsync(socketStream, context.RequestAborted),
                socketStream.CopyToAsync(stream, context.RequestAborted)
            );
        }
        catch (Exception e)
        {
            Console.WriteLine("Disconnecting" + e.Message);
            throw;
        }
    }
}
```

Open `Program.cs`:

```csharp
using Taibai.Server;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions());

builder.Host.ConfigureHostOptions(host => { host.ShutdownTimeout = TimeSpan.FromSeconds(1d); });

builder.Services.AddSingleton<ClientMiddleware>();

var app = builder.Build();

app.Map("/server", app =>
{
    app.Use(Middleware);

    static async Task Middleware(HttpContext context, RequestDelegate _)
    {
        await ServerService.StartAsync(context);
    }
});

app.Map("/client", app => { app.UseMiddleware<ClientMiddleware>(); });

app.Run();
```

Here, we hand over all server routes to `ServerService.StartAsync`, which the server will request.

And `/client` is assigned to the `ClientMiddleware`.

## Creating the Client

Above, we implemented the server. In fact, the server logic can be fully integrated into an existing WebApi project, and the code isn't very long.

For the client, we create a console project named `Taibai.Client`, depending on the `Taibai.Core` project.

Since our client is special—the one deployed on the server doesn't need to listen on a port, it just needs to forward server data to a specified address—we need to separate the implementation for the server-deployed client and the local client. We name the server-deployed client `MonitorClient.cs`.

`ClientOption.cs` is used to pass the client address configuration.

```csharp
public class ClientOption
{
    /// <summary>
    /// Service address
    /// </summary>
    public string ServiceUri { get; set; }
    
}
```

`MonitorClient.cs`, as the forwarding client on the server.

```csharp
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using Taibai.Core;

namespace Taibai.Client;

public class MonitorClient(ClientOption option)
{
    private string Protocol = "taibai";
    private readonly HttpMessageInvoker httpClient = new(CreateDefaultHttpHandler(), true);
    private readonly Socket socket = new(SocketType.Stream, ProtocolType.Tcp);

    private static SocketsHttpHandler CreateDefaultHttpHandler()
    {
        return new SocketsHttpHandler
        {
            // Allow multiple HTTP/2 connections
            EnableMultipleHttp2Connections = true,
            // Set connection timeout
            ConnectTimeout = TimeSpan.FromSeconds(60),
            SslOptions = new SslClientAuthenticationOptions
            {
                // Since we don't have certificates, we set this to true
                RemoteCertificateValidationCallback = (_, _, _, _) => true,
            },
        };
    }

    public async Task TransportAsync(CancellationToken cancellationToken)
    {
        Console.WriteLine("Connecting!");

        // Hardcoding remote address for testing
        await socket.ConnectAsync(new IPEndPoint(IPAddress.Parse("192.168.31.250"), 3389), cancellationToken);

        Console.WriteLine("Connected successfully");

        // Convert Socket to stream
        var stream = new NetworkStream(socket);
        try
        {
            // Create server connection and return an H2 stream
            var serverStream = await this.CreateServerConnectionAsync(cancellationToken);

            Console.WriteLine("Connected to server successfully");

            // Connect the two streams for duplex communication. Data transfer is automatic.
            await Task.WhenAll(
                stream.CopyToAsync(serverStream, cancellationToken),
                serverStream.CopyToAsync(stream, cancellationToken)
            );
        }
        catch (Exception ex)
        {
            Console.WriteLine(ex.Message);
            throw;
        }
    }

    /// <summary>
    /// Create server connection
    /// </summary> 
    /// <param name="cancellationToken"></param>
    /// <exception cref="OperationCanceledException"></exception>
    /// <returns></returns>
    public async Task<SafeWriteStream> CreateServerConnectionAsync(CancellationToken cancellationToken)
    {
        var stream = await Http20ConnectServerAsync(cancellationToken);
        return new SafeWriteStream(stream);
    }

    /// <summary>
    /// Create HTTP/2 connection
    /// </summary>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    private async Task<Stream> Http20ConnectServerAsync(CancellationToken cancellationToken)
    {
        var serverUri = new Uri(option.ServiceUri);
        // Use Connect method to establish a duplex stream
        var request = new HttpRequestMessage(HttpMethod.Connect, serverUri);
        // If Connect is used, Protocol must be set
        request.Headers.Protocol = Protocol;
        // Set HTTP/2 version
        request.Version = HttpVersion.Version20;
        
        // Ensure request is HTTP/2
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;

        // Set timeout to cancel connection on timeout
        using var timeoutTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var linkedTokenSource =
            CancellationTokenSource.CreateLinkedTokenSource(timeoutTokenSource.Token, cancellationToken);

        // Send request and wait for response
        var httpResponse = await this.httpClient.SendAsync(request, linkedTokenSource.Token);

        // Return H2 stream for data transmission
        return await httpResponse.Content.ReadAsStreamAsync(linkedTokenSource.Token);
    }
}
```

Create our local client implementation.

`Client.cs` is the service deployed locally. It listens on local port 60112 and forwards this port's data to our server, which uses the provided `name` to find the specified client for interaction.

```csharp
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using Taibai.Core;
using HttpMethod = System.Net.Http.HttpMethod;

namespace Taibai.Client;


public class Client
{
    private readonly ClientOption option;

    private string Protocol = "taibai";
    private readonly HttpMessageInvoker httpClient;
    private readonly Socket socket;

    public Client(ClientOption option)
    {
        this.option = option;
        this.httpClient = new HttpMessageInvoker(CreateDefaultHttpHandler(), true);

        this.socket = new Socket(SocketType.Stream, ProtocolType.Tcp);

        // Listen on local port
        this.socket.Bind(new IPEndPoint(IPAddress.Loopback, 60112));
        this.socket.Listen(10);
    }

    private static SocketsHttpHandler CreateDefaultHttpHandler()
    {
        return new SocketsHttpHandler
        {
            // Allow multiple HTTP/2 connections
            EnableMultipleHttp2Connections = true,
            ConnectTimeout = TimeSpan.FromSeconds(60),
            ResponseDrainTimeout = TimeSpan.FromSeconds(60),  
            SslOptions = new SslClientAuthenticationOptions
            {
                // Since we don't have certificates, set to true
                RemoteCertificateValidationCallback = (sender, certificate, chain, sslPolicyErrors) => true,
            },
        };
    }

    public async Task TransportAsync(CancellationToken cancellationToken)
    {
        Console.WriteLine("Listening on 60112");

        // Wait for client connection
        var client = await this.socket.AcceptAsync(cancellationToken);

        Console.WriteLine("Accepted connection from " + client.RemoteEndPoint);

        try
        {
            // Convert Socket to stream
            var stream = new NetworkStream(client);

            // Create server connection and return an H2 stream
            var serverStream = await this.CreateServerConnectionAsync(cancellationToken);

            Console.WriteLine("Connected to server");

            // Connect two streams for duplex communication.
            await Task.WhenAll(
                stream.CopyToAsync(serverStream, cancellationToken),
                serverStream.CopyToAsync(stream, cancellationToken)
            );
        }
        catch (Exception e)
        {
            Console.WriteLine(e);
            throw;
        }
    }

    /// <summary>
    /// Create connection with server
    /// </summary> 
    /// <param name="cancellationToken"></param>
    /// <exception cref="OperationCanceledException"></exception>
    /// <returns></returns>
    public async Task<SafeWriteStream> CreateServerConnectionAsync(CancellationToken cancellationToken)
    {
        var stream = await this.Http20ConnectServerAsync(cancellationToken);
        return new SafeWriteStream(stream);
    }

    private async Task<Stream> Http20ConnectServerAsync(CancellationToken cancellationToken)
    {
        var serverUri = new Uri(option.ServiceUri);
        // Use Connect method for duplex stream
        var request = new HttpRequestMessage(HttpMethod.Connect, serverUri);

        // Protocol must be set for server recognition
        request.Headers.Protocol = Protocol;
        // Set HTTP/2 version
        request.Version = HttpVersion.Version20;
        // Force HTTP/2
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;

        using var timeoutTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var linkedTokenSource =
            CancellationTokenSource.CreateLinkedTokenSource(timeoutTokenSource.Token, cancellationToken);

        // Send request, wait for server verification.
        var httpResponse = await this.httpClient.SendAsync(request, linkedTokenSource.Token);

        // Return stream
        return await httpResponse.Content.ReadAsStreamAsync(linkedTokenSource.Token);
    }
}
```

Then, in `Program.cs`, we wrap a simple console version.

```csharp
using Taibai.Client;

const string commandTemplate = @"

Currently in Taibai Client, enter the following commands:

- `help` Show help
- `monitor` Use monitor mode: listen on local port and forward traffic to a specified server address
    - `monitor=https://localhost:7153/server?name=test` Listen on local port and forward to server client named 'test'
- `client` Use client mode: connect to a specified server address and forward traffic to local port
    - `client=https://localhost:7153/client?name=test` Connect to server as client named 'test', forward to local port
- `exit` Exit

Enter command:

";

while (true)
{
    Console.WriteLine(commandTemplate);

    var command = Console.ReadLine();


    if (command?.StartsWith("monitor=") == true)
    {
        var client = new MonitorClient(new ClientOption()
        {
            ServiceUri = command[8..]
        });

        await client.TransportAsync(new CancellationToken());
    }
    else if (command?.StartsWith("client=") == true)
    {
        var client = new Client(new ClientOption()
        {
            ServiceUri = command[7..]
        });

        await client.TransportAsync(new CancellationToken());
    }
    else if (command == "help")
    {
        Console.WriteLine(commandTemplate);
    }
    else if (command == "exit")
    {
        Console.WriteLine("Bye!");
        break;
    }
    else
    {
        Console.WriteLine("Unknown command");
    }
}
```

We provided commands to use a specific mode to connect the client.

Now, publish `Taibai.Client`. After publishing, start `Taibai.Server` using your IDE. Please note that you must start it using HTTPS, as HTTP does not support H2!

Then, open two console windows for the client: one as the monitoring `monitor` and one as the `client` connecting to our server.

![](https://img2024.cnblogs.com/blog/2415052/202404/2415052-20240430012918291-1626096563.png)

![](https://img2024.cnblogs.com/blog/2415052/202404/2415052-20240430012922918-1902236194.png)

Then, use Remote Desktop to access `127.0.0.1:60112`, and you will find the connection is successful! If you followed the code, you have succeeded. Yay! You've acquired an awesome skill taught by the "Double Cultivation Method" of Microsoft MVP token!

![](https://img2024.cnblogs.com/blog/2415052/202404/2415052-20240430012928889-372474218.png)

## Technical Exchange & Sharing

From Microsoft MVP token

[token | Most Valuable Professional (microsoft.com)](https://mvp.microsoft.com/zh-CN/mvp/profile/9dad415c-1eb1-4361-9088-f3dd0d402917)

Technical exchange group: 737776595 

Of course, if you need the Demo code, you can contact me via WeChat `wk28u9123456789`.
