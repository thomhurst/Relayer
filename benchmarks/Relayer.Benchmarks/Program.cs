using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Running;

#if CONFIRMED_SEND_COMPARISON
if (args is ["--confirmed-send", "native" or "relayer"])
{
    await new Relayer.Benchmarks.RabbitMqSendBenchmarks().CompareAsync(args[1]);
    return;
}

#endif

// Collect allocation stacks in separate profiler executions. Their timings are diagnostic;
// the ordinary native comparisons remain the acceptance measurements.
var config = Environment.GetEnvironmentVariable("RELAYER_NATS_ALLOCATION_PROFILE") == "1"
    || Environment.GetEnvironmentVariable("RELAYER_KAFKA_ALLOCATION_PROFILE") == "1"
    ? ManualConfig.Create(DefaultConfig.Instance).AddDiagnoser(new EventPipeProfiler(EventPipeProfile.GcVerbose))
    : null;
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args, config);
