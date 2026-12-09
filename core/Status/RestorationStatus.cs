namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// Status of the restoration of a state store partition, see <see cref="RestorationInfo.Status"/>.
    /// If <see cref="IStreamConfig.InnerExceptionHandler"/> answers <see cref="ExceptionHandlerResponse.CONTINUE"/>
    /// for an error of a stream thread, the thread keeps running and its unfinished restorations become <see cref="Cancelled"/>, not <see cref="Failed"/>.
    /// A deserialization or a production exception always stops the thread without asking this handler: its unfinished restorations become <see cref="Failed"/>.
    /// The handler is not consulted for the global stream thread either: the failure of the restoration of a global store is always <see cref="Failed"/>.
    /// </summary>
    public enum RestorationStatus
    {
        /// <summary>
        /// The restoration is registered but not started yet.
        /// </summary>
        NotStarted,
        /// <summary>
        /// The state store is being restored from its changelog topic.
        /// </summary>
        Restoring,
        /// <summary>
        /// The restoration is complete. The entry disappears when the partition is unregistered.
        /// </summary>
        Restored,
        /// <summary>
        /// The restoration was interrupted by an error that stopped its thread, or the restoration of a global store failed
        /// (the original exception is rethrown unchanged).
        /// The entry stays visible until the partition is registered again.
        /// </summary>
        Failed,
        /// <summary>
        /// The partition was revoked or the thread was closed before the end of the restoration: there is nothing left to restore
        /// for this thread, so this status does not prevent <see cref="KafkaStreamStatus.AreStoresRestored"/>.
        /// The entry stays visible until the partition is registered again.
        /// </summary>
        Cancelled
    }
}
