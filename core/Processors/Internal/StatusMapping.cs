using System;

namespace Streamiz.Kafka.Net.Processors.Internal
{
    /// <summary>
    /// Mapping between the internal thread states and the public status types.
    /// </summary>
    internal static class StatusMapping
    {
        internal static StreamThreadState ToPublic(ThreadState s)
            => s.Ordinal switch
            {
                0 => StreamThreadState.Created,
                1 => StreamThreadState.Starting,
                2 => StreamThreadState.PartitionsRevoked,
                3 => StreamThreadState.PartitionsAssigned,
                4 => StreamThreadState.Running,
                5 => StreamThreadState.PendingShutdown,
                6 => StreamThreadState.Dead,
                _ => throw new ArgumentOutOfRangeException(nameof(s), s.Ordinal, "Unknown stream thread state")
            };

        internal static GlobalStreamThreadState ToPublic(GlobalThreadState s)
            => s.Ordinal switch
            {
                0 => GlobalStreamThreadState.Created,
                1 => GlobalStreamThreadState.Running,
                2 => GlobalStreamThreadState.PendingShutdown,
                3 => GlobalStreamThreadState.Dead,
                _ => throw new ArgumentOutOfRangeException(nameof(s), s.Ordinal, "Unknown global stream thread state")
            };

        // both values are read on the monotonic clock, a timestamp captured after nowMs must not give a negative duration
        internal static TimeSpan Elapsed(long nowMs, long sinceMs)
            => TimeSpan.FromMilliseconds(Math.Max(nowMs - sinceMs, 0));
    }
}
