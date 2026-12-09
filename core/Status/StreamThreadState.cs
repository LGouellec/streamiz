namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// States a stream thread can be in, see <see cref="StreamThreadStatus.State"/>.
    /// Every state before <see cref="PendingShutdown"/> can go to it, because the client can be closed at any time; <see cref="PendingShutdown"/> then ends in <see cref="Dead"/>.
    /// </summary>
    public enum StreamThreadState
    {
        /// <summary>
        /// The thread is created but not started yet.
        /// </summary>
        Created = 0,
        /// <summary>
        /// The thread is starting and has not received its first partitions assignment yet.
        /// </summary>
        Starting = 1,
        /// <summary>
        /// The partitions of the thread were revoked, a rebalance is in progress.
        /// </summary>
        PartitionsRevoked = 2,
        /// <summary>
        /// Partitions are assigned to the thread, which restores its state stores before it starts processing.
        /// </summary>
        PartitionsAssigned = 3,
        /// <summary>
        /// The thread is processing records.
        /// </summary>
        Running = 4,
        /// <summary>
        /// The thread is shutting down, it is not counted in <see cref="KafkaStreamStatus.AliveStreamThreads"/>.
        /// </summary>
        PendingShutdown = 5,
        /// <summary>
        /// The thread is stopped, it is not counted in <see cref="KafkaStreamStatus.AliveStreamThreads"/>.
        /// </summary>
        Dead = 6
    }
}
