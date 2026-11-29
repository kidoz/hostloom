using System.Diagnostics.Metrics;

namespace HostLoom.Examples.Actors;

internal static class RegionalCatalogMetrics
{
    // The catalog executable owns one actor system. All three counters are cumulative for that system.
    internal static void Write(TextWriter output)
    {
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (
                instrument.Meter.Name == "HostLoom.Actors"
                && instrument.Name
                    is "hostloom.actors.full"
                        or "hostloom.actors.ask_timeouts"
                        or "hostloom.actors.faults"
            )
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, _, _) =>
                output.WriteLine(FormattableString.Invariant($"{instrument.Name} {value}"))
        );
        listener.Start();
        listener.RecordObservableInstruments();
    }
}
