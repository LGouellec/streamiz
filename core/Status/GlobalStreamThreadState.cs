namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// States the global stream thread can be in, see <see cref="GlobalStreamThreadStatus.State"/>.
    /// Every state before <see cref="PendingShutdown"/> can go to it, because the client can be closed at any time; <see cref="PendingShutdown"/> then ends in <see cref="Dead"/>.
    /// </summary>
    public enum GlobalStreamThreadState
    {
        /// <summary>
        /// The thread is created and does not consume its global topics yet: its global stores are initialized and restored in this state.
        /// </summary>
        Created = 0,
        /// <summary>
        /// The thread consumes its global topics and keeps its global stores up to date.
        /// </summary>
        Running = 1,
        /// <summary>
        /// The thread is shutting down.
        /// </summary>
        PendingShutdown = 2,
        /// <summary>
        /// The thread is stopped. The client is then in the <see cref="KafkaStream.State.ERROR"/> state, unless it was closed.
        /// </summary>
        Dead = 3
    }
}
