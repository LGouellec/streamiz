using System;

namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// Read-only snapshot of a stream thread, see <see cref="KafkaStreamStatus.StreamThreads"/>.
    /// Durations are measured on a monotonic clock and are never negative.
    /// </summary>
    public sealed class StreamThreadStatus
    {
        /// <summary>
        /// Name of the stream thread.
        /// </summary>
        public string Name { get; }

        /// <summary>
        /// State of the stream thread.
        /// </summary>
        public StreamThreadState State { get; }

        /// <summary>
        /// Elapsed time since the last state change of the stream thread, or since its creation if the state never changed.
        /// A repeated rebalance state (PartitionsRevoked after PartitionsRevoked, PartitionsAssigned after PartitionsAssigned) restarts it too,
        /// so it is not always the time spent in the current state.
        /// </summary>
        public TimeSpan SinceLastStateChange { get; }

        /// <summary>
        /// Elapsed time since the start of the last poll of the main consumer, or <c>null</c> if the thread never polled.
        /// It keeps growing during a restoration or a rebalance, because the main consumer is not polled then.
        /// To tell a restoration that makes progress from a stalled one, use <see cref="RestorationInfo.SinceLastProgress"/>.
        /// </summary>
        public TimeSpan? SinceLastPoll { get; }

        /// <summary>
        /// Elapsed time since the last commit round that completed, or since the creation of the thread if no round has completed yet.
        /// A round skipped because a rebalance is in progress does not count; a round counts even when no task had anything to commit.
        /// </summary>
        public TimeSpan SinceLastCommit { get; }

        internal StreamThreadStatus(
            string name,
            StreamThreadState state,
            TimeSpan sinceLastStateChange,
            TimeSpan? sinceLastPoll,
            TimeSpan sinceLastCommit)
        {
            Name = name;
            State = state;
            SinceLastStateChange = sinceLastStateChange;
            SinceLastPoll = sinceLastPoll;
            SinceLastCommit = sinceLastCommit;
        }
    }
}
