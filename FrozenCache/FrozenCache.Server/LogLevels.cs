using Microsoft.Extensions.Configuration;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace FrozenCache.Server;

/// <summary>
///     Serilog's minimum levels from the usual .NET section <c>Logging:LogLevel</c>: <c>Default</c> (Information when
///     absent) and one override per other entry (a category prefix, e.g. <c>Microsoft.AspNetCore</c>). So
///     <c>appsettings.json</c> and variables such as <c>Logging__LogLevel__Default=Warning</c> apply, as they do
///     without Serilog.
/// </summary>
public static class LogLevels
{
    public static LoggerConfiguration ApplyLevels(this LoggerConfiguration logger, IConfiguration configuration)
    {
        var section = configuration.GetSection("Logging:LogLevel");
        logger.MinimumLevel.Is(Parse(section["Default"]) ?? LogEventLevel.Information);

        foreach (var entry in section.GetChildren())
        {
            if (entry.Key.Equals("Default", StringComparison.OrdinalIgnoreCase))
                continue;

            if (Parse(entry.Value) is { } level)
                logger.MinimumLevel.Override(entry.Key, level);
        }

        return logger;
    }

    /// <summary>A .NET level name as Serilog's level (None = off), or null if it is not one.</summary>
    public static LogEventLevel? Parse(string? level) => level?.Trim().ToLowerInvariant() switch
    {
        "trace" => LogEventLevel.Verbose,
        "debug" => LogEventLevel.Debug,
        "information" => LogEventLevel.Information,
        "warning" => LogEventLevel.Warning,
        "error" => LogEventLevel.Error,
        "critical" => LogEventLevel.Fatal,
        "none" => LevelAlias.Off,
        _ => null
    };
}
