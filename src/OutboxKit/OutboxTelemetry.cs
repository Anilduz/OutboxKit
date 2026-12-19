using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace OutboxKit;

/// <summary>OpenTelemetry sources. Register with <c>AddSource(OutboxTelemetry.Name)</c> / <c>AddMeter(OutboxTelemetry.Name)</c>.</summary>
public static class OutboxTelemetry
{
    public const string Name = "OutboxKit";

    public static readonly ActivitySource ActivitySource = new(Name);

    private static readonly Meter Meter = new(Name);

    internal static readonly Counter<long> Dispatched =
        Meter.CreateCounter<long>("outboxkit.messages.dispatched", "{message}", "Messages published to the transport");

    internal static readonly Counter<long> Failed =
        Meter.CreateCounter<long>("outboxkit.messages.failed", "{message}", "Publish attempts that failed");

    internal static readonly Histogram<double> Lag =
        Meter.CreateHistogram<double>("outboxkit.messages.lag", "s", "Time from enqueue to successful publish");

    internal static readonly Counter<long> InboxDuplicates =
        Meter.CreateCounter<long>("outboxkit.inbox.duplicates", "{message}", "Redelivered messages skipped by the inbox");

    internal const string TraceParentHeader = "traceparent";
    internal const string TraceStateHeader = "tracestate";

    internal static void Inject(Activity? activity, IDictionary<string, string> headers)
    {
        if (activity is null)
        {
            return;
        }

        headers[TraceParentHeader] = activity.Id!;
        if (!string.IsNullOrEmpty(activity.TraceStateString))
        {
            headers[TraceStateHeader] = activity.TraceStateString;
        }
    }

    internal static ActivityContext Extract(IReadOnlyDictionary<string, string> headers)
    {
        headers.TryGetValue(TraceParentHeader, out var parent);
        headers.TryGetValue(TraceStateHeader, out var state);
        return ActivityContext.TryParse(parent, state, out var context) ? context : default;
    }
}
