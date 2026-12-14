using System;

namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// Read-only snapshot of the global stream thread, see <see cref="KafkaStreamStatus.GlobalThread"/>.
    /// Durations are measured on a monotonic clock and are never negative.
    /// </summary>
    public sealed class GlobalStreamThreadStatus
    {
        /// <summary>
        /// Name of the global stream thread.
        /// </summary>
        public string Name { get; }

        /// <summary>
        /// State of the global stream thread.
        /// </summary>
        public GlobalStreamThreadState State { get; }

        /// <summary>
        /// Elapsed time since the last state change of the global stream thread, or since its creation if the state never changed.
        /// </summary>
        public TimeSpan SinceLastStateChange { get; }

        internal GlobalStreamThreadStatus(string name, GlobalStreamThreadState state, TimeSpan sinceLastStateChange)
        {
            Name = name;
            State = state;
            SinceLastStateChange = sinceLastStateChange;
        }
    }
}
