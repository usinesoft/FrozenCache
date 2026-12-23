using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using Messages;

namespace CacheClient;

/// <summary>Opens a TCP connection to a server, wrapped in TLS when asked: shared by the connectors.</summary>
internal static class ConnectionOpener
{
    /// <summary>
    ///     The connection's stream, or null with <paramref name="error" /> set when the server can't be reached or the
    ///     TLS handshake fails.
    /// </summary>
    public static Stream? Open(string host, int port, bool useSsl, bool validateServerCertificate,
        out TcpClient? client, out string? error)
    {
        client = null;
        error = null;

        try
        {
            // accept hostname, IPV4 or IPV6 address
            if (!IPAddress.TryParse(host, out var address))
                address = Dns.GetHostEntry(host).AddressList
                    .FirstOrDefault(x => x.AddressFamily == AddressFamily.InterNetwork);

            if (address == null)
                throw new CacheException($"Unable to resolve host:{host}");

            client = new TcpClient();
            client.Connect(address, port);
            client.NoDelay = true; // Disable Nagle's algorithm for low latency

            if (!client.Connected)
            {
                error = $"Could not connect to {host}:{port}";
                return null;
            }

            var networkStream = client.GetStream();

            if (!useSsl)
                return networkStream;

            var sslStream = new SslStream(networkStream, false,
                validateServerCertificate ? null : (_, _, _, _) => true);

            try
            {
                sslStream.AuthenticateAsClient(host);
                return sslStream;
            }
            catch (Exception ex) when (ex is AuthenticationException or IOException)
            {
                // A plain-text server responding to a TLS ClientHello (or a certificate that fails
                // validation) both surface here. Either way, tell the caller exactly what to check.
                error =
                    $"SSL handshake with {host}:{port} failed: {ex.Message}. This client has useSsl=true - " +
                    "check that the server has ServerSettings:UseSsl enabled with a valid certificate.";
                sslStream.Dispose();
                client.Close();
                return null;
            }
        }
        catch (SocketException ex)
        {
            error = $"Could not connect to {host}:{port}: {ex.Message}";
            return null;
        }
    }
}
