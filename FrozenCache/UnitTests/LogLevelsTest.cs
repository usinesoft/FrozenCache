using FrozenCache.Server;
using Microsoft.Extensions.Configuration;
using NUnit.Framework;
using Serilog;
using Serilog.Events;

namespace UnitTests;

/// <summary>Serilog's levels from <c>Logging:LogLevel</c> (<see cref="LogLevels"/>).</summary>
public class LogLevelsTest
{
    private static Serilog.Core.Logger Create(params (string Key, string Value)[] settings)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(settings.Select(s => new KeyValuePair<string, string?>(s.Key, s.Value)))
            .Build();
        return new LoggerConfiguration().ApplyLevels(configuration).CreateLogger();
    }

    [Test]
    public void InformationWhenNothingIsConfigured()
    {
        using var logger = Create();
        Assert.That(logger.IsEnabled(LogEventLevel.Information), Is.True);
        Assert.That(logger.IsEnabled(LogEventLevel.Debug), Is.False);
    }

    [Test]
    public void TheDefaultAndTheCategoriesComeFromTheConfiguration()
    {
        using var logger = Create(("Logging:LogLevel:Default", "Warning"), ("Logging:LogLevel:Microsoft.AspNetCore", "Error"),
            ("Logging:LogLevel:FrozenCache", "Debug"));

        using (Assert.EnterMultipleScope())
        {
            Assert.That(logger.IsEnabled(LogEventLevel.Information), Is.False);
            Assert.That(logger.IsEnabled(LogEventLevel.Warning), Is.True);
            Assert.That(logger.ForContext(Serilog.Core.Constants.SourceContextPropertyName, "Microsoft.AspNetCore.Hosting")
                .IsEnabled(LogEventLevel.Warning), Is.False);
            Assert.That(logger.ForContext(Serilog.Core.Constants.SourceContextPropertyName, "FrozenCache.Server.HostedTcpServer")
                .IsEnabled(LogEventLevel.Debug), Is.True);
        }
    }

    [TestCase("Trace", LogEventLevel.Verbose)]
    [TestCase("critical", LogEventLevel.Fatal)]
    [TestCase(" None ", (LogEventLevel)6)] // off: above Fatal
    [TestCase("nonsense", null)]
    public void DotNetLevelNamesMapToSerilogLevels(string name, LogEventLevel? expected) =>
        Assert.That(LogLevels.Parse(name), Is.EqualTo(expected));
}
