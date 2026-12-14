using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;

namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// Read-only snapshot of the internal state of a <see cref="KafkaStream"/>, returned by <see cref="KafkaStream.GetStatus()"/>.
    /// Streamiz does not provide any health check: the snapshot only exposes facts, the application decides its own
    /// liveness and readiness policy.
    /// <para>
    /// Each element of the snapshot is read atomically, but the elements can be captured a few microseconds apart.
    /// <see cref="AliveStreamThreads"/> and <see cref="AreStoresRestored"/> are computed from the captured data,
    /// so they are always consistent with <see cref="StreamThreads"/> and <see cref="Restorations"/>.
    /// </para>
    /// </summary>
    public sealed class KafkaStreamStatus
    {
        /// <summary>
        /// State of the client.
        /// </summary>
        public KafkaStream.State State { get; }

        /// <summary>
        /// Status of each stream thread. Never <c>null</c>, and never modified after the snapshot is taken.
        /// </summary>
        public IReadOnlyList<StreamThreadStatus> StreamThreads { get; }

        /// <summary>
        /// Status of the global stream thread, or <c>null</c> if the topology has no global store.
        /// </summary>
        public GlobalStreamThreadStatus GlobalThread { get; }

        /// <summary>
        /// Number of stream threads the client is expected to run, see <see cref="IStreamConfig.NumStreamThreads"/>,
        /// or <c>0</c> if the topology has no sub-topology.
        /// Compare it with <see cref="AliveStreamThreads"/> to detect a lost thread.
        /// </summary>
        public int ExpectedStreamThreads { get; }

        /// <summary>
        /// Number of stream threads that are neither <see cref="StreamThreadState.Dead"/> nor
        /// <see cref="StreamThreadState.PendingShutdown"/> (same rule as the <c>stream_threads</c> metric).
        /// <see cref="StreamThreadState.Created"/> and <see cref="StreamThreadState.Starting"/> threads count as alive.
        /// </summary>
        public int AliveStreamThreads { get; }

        /// <summary>
        /// Restorations of the state stores, including the global stores. Never <c>null</c>, and never modified after
        /// the snapshot is taken.
        /// A <see cref="RestorationStatus.Restored"/> entry disappears once its partition is unregistered, whereas
        /// <see cref="RestorationStatus.Cancelled"/> and <see cref="RestorationStatus.Failed"/> entries stay visible
        /// until the partition is registered again.
        /// </summary>
        public IReadOnlyList<RestorationInfo> Restorations { get; }

        /// <summary>
        /// <c>true</c> if no restoration is <see cref="RestorationStatus.NotStarted"/>, <see cref="RestorationStatus.Restoring"/>
        /// or <see cref="RestorationStatus.Failed"/>. A <see cref="RestorationStatus.Cancelled"/> restoration does not
        /// prevent it, because there is nothing left to restore for its thread.
        /// Combine it with a <see cref="State"/> equal to <see cref="KafkaStream.State.RUNNING"/>: it is <c>true</c> as long as no restoration
        /// blocks it, so also before the first assignment or between the restoration of two global stores (the next one is not registered yet),
        /// while the client is not <see cref="KafkaStream.State.RUNNING"/> yet.
        /// </summary>
        public bool AreStoresRestored { get; }

        internal KafkaStreamStatus(
            KafkaStream.State state,
            IReadOnlyList<StreamThreadStatus> streamThreads,
            GlobalStreamThreadStatus globalThread,
            int expectedStreamThreads,
            IReadOnlyList<RestorationInfo> restorations)
        {
            State = state;
            StreamThreads = ReadOnlyCopy(streamThreads);
            GlobalThread = globalThread;
            ExpectedStreamThreads = expectedStreamThreads;
            Restorations = ReadOnlyCopy(restorations);
            AliveStreamThreads = StreamThreads.Count(t =>
                t.State != StreamThreadState.Dead && t.State != StreamThreadState.PendingShutdown);
            AreStoresRestored = !Restorations.Any(r => IsBlocking(r.Status));
        }

        private static IReadOnlyList<T> ReadOnlyCopy<T>(IReadOnlyList<T> source)
            => new ReadOnlyCollection<T>(source == null ? new List<T>() : new List<T>(source));

        // a cancelled restoration does not block: the partition was revoked or the thread closed, nothing is left to restore
        private static bool IsBlocking(RestorationStatus status)
            => status == RestorationStatus.NotStarted
               || status == RestorationStatus.Restoring
               || status == RestorationStatus.Failed;
    }
}
