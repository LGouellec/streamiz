using System;
using Confluent.Kafka;

namespace Streamiz.Kafka.Net
{
    /// <summary>
    /// Read-only snapshot of the restoration of one state store partition, see <see cref="KafkaStreamStatus.Restorations"/>.
    /// Durations are measured on a monotonic clock and are never negative.
    /// </summary>
    public sealed class RestorationInfo
    {
        /// <summary>
        /// Name of the state store.
        /// </summary>
        public string StoreName { get; }

        /// <summary>
        /// Partition of the changelog topic being restored. For a global store, partition of its source topic.
        /// </summary>
        public TopicPartition TopicPartition { get; }

        /// <summary>
        /// Name of the stream thread, or of the global stream thread, that owns the restoration.
        /// </summary>
        public string ThreadName { get; }

        /// <summary>
        /// Status of the restoration.
        /// </summary>
        public RestorationStatus Status { get; }

        /// <summary>
        /// Last restored offset (inclusive), or <c>null</c> if it is not known yet.
        /// </summary>
        public long? CurrentOffset { get; }

        /// <summary>
        /// End offset of the restoration, i.e. the high watermark of the partition (exclusive), or <c>null</c> if it is not known yet.
        /// </summary>
        public long? EndOffset { get; }

        /// <summary>
        /// Upper bound of the number of records left to restore: <c>0</c> if <see cref="Status"/> is
        /// <see cref="RestorationStatus.Restored"/>, <c>null</c> if <see cref="EndOffset"/> is unknown,
        /// <c>max(EndOffset - 1 - (CurrentOffset ?? -1), 0)</c> otherwise.
        /// It is an upper bound because the offsets between <see cref="CurrentOffset"/> and <see cref="EndOffset"/>
        /// can hold no record (log compaction, transaction markers).
        /// </summary>
        public long? RemainingRecords { get; }

        /// <summary>
        /// Elapsed time since the last change of this entry (registration, start, batch, end, failure or cancellation).
        /// A high value while <see cref="Status"/> is <see cref="RestorationStatus.Restoring"/> reveals a stalled restoration.
        /// </summary>
        public TimeSpan SinceLastProgress { get; }

        internal RestorationInfo(
            string storeName,
            TopicPartition topicPartition,
            string threadName,
            RestorationStatus status,
            long? currentOffset,
            long? endOffset,
            TimeSpan sinceLastProgress)
        {
            StoreName = storeName;
            TopicPartition = topicPartition;
            ThreadName = threadName;
            Status = status;
            CurrentOffset = currentOffset;
            EndOffset = endOffset;
            RemainingRecords = ComputeRemainingRecords(status, currentOffset, endOffset);
            SinceLastProgress = sinceLastProgress;
        }

        private static long? ComputeRemainingRecords(RestorationStatus status, long? currentOffset, long? endOffset)
        {
            if (status == RestorationStatus.Restored)
                return 0;
            if (!endOffset.HasValue)
                return null;
            // the end offset is exclusive and the current offset inclusive: the last offset to restore is EndOffset - 1
            return Math.Max(endOffset.Value - 1 - (currentOffset ?? -1), 0);
        }
    }
}
