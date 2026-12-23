namespace FrozenCache.Server;

/// <summary>Process-wide socket settings of the .NET runtime, applied before the first socket is created.</summary>
public static class SocketTuning
{
    /// <summary>The runtime's switch: "1" runs socket continuations on the polling thread (Linux and macOS only).</summary>
    public const string InlineCompletionsVariable = "DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS";

    /// <summary>
    ///     On Linux (and macOS), runs socket continuations on the thread that polls the sockets instead of handing each
    ///     one to the thread pool: one thread wake-up less per request. The price: code that runs long after a receive
    ///     delays every socket of that polling thread, so the server answers point requests there and moves the rest
    ///     to the thread pool (feeds, streams, and a multiplexed batch after 50 µs).
    ///     <para>
    ///         Must run before the first socket is created. Leaves an explicit setting of
    ///         <see cref="InlineCompletionsVariable" /> alone: set it to 0 to keep the runtime's default. Does nothing
    ///         on Windows (I/O completion ports, no such switch).
    ///     </para>
    /// </summary>
    /// <returns>Whether inline completions are on.</returns>
    public static bool EnableInlineCompletions()
    {
        if (OperatingSystem.IsWindows())
            return false;

        var current = Environment.GetEnvironmentVariable(InlineCompletionsVariable);
        if (current is null)
        {
            Environment.SetEnvironmentVariable(InlineCompletionsVariable, "1");
            return true;
        }

        return current == "1";
    }
}
