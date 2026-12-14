using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using Confluent.Kafka;
using Streamiz.Kafka.Net.Crosscutting;

namespace Streamiz.Kafka.Net.Processors.Internal
{
    /// <summary>
    /// Thread-safe registry of the restoration of every state store partition, source of <see cref="KafkaStreamStatus.Restorations"/>.
    /// It is written by the restoration events (start, batch, end) and by the register / cancel / fail hooks of the changelog readers,
    /// and read by <see cref="Snapshot"/>.
    /// Every method is total: a <c>null</c> store name or topic partition is ignored and nothing throws.
    /// A restoration event (start, batch, end) only updates a registered entry that is <see cref="RestorationStatus.NotStarted"/> or
    /// <see cref="RestorationStatus.Restoring"/>: an event on an unknown partition, or a late event on a finished entry, is ignored.
    /// One private lock protects the entries. No other lock is taken, and no logging or callback happens while it is held,
    /// so the critical sections stay short (at worst one pass over the entries) and a snapshot waits on nothing else.
    /// </summary>
    internal sealed class RestorationTracker
    {
        private sealed class Entry
        {
            internal string Owner { get; set; }
            internal RestorationStatus Status { get; set; }
            internal long? CurrentOffset { get; set; }
            internal long? EndOffset { get; set; }
            internal long LastProgressMs { get; set; }
        }

        private readonly object entriesLock = new();
        private readonly Dictionary<(string store, TopicPartition tp), Entry> entries = new();

        /// <summary>
        /// Creates or replaces the entry of a partition: owned by <paramref name="owner"/> (name of its thread),
        /// <see cref="RestorationStatus.NotStarted"/>, offsets unknown.
        /// </summary>
        internal void Register(string owner, string storeName, TopicPartition topicPartition)
        {
            if (!CanTrack(storeName, topicPartition))
                return;

            lock (entriesLock)
            {
                entries[(storeName, topicPartition)] = new Entry
                {
                    Owner = owner,
                    Status = RestorationStatus.NotStarted,
                    LastProgressMs = MonotonicClock.CurrentMs
                };
            }
        }

        /// <summary>
        /// The restoration starts: <see cref="RestorationStatus.Restoring"/>, with the offsets of the start event
        /// (a negative offset, like <c>Offset.Beginning</c>, is unknown).
        /// </summary>
        internal void OnStart(string storeName, TopicPartition topicPartition, long startOffset, long endOffset)
        {
            if (!CanTrack(storeName, topicPartition))
                return;

            lock (entriesLock)
            {
                if (!TryGetPending(storeName, topicPartition, out var entry))
                    return;

                entry.Status = RestorationStatus.Restoring;
                entry.CurrentOffset = KnownOffset(startOffset);
                entry.EndOffset = KnownOffset(endOffset);
                entry.LastProgressMs = MonotonicClock.CurrentMs;
            }
        }

        /// <summary>
        /// A batch is restored: <see cref="RestorationStatus.Restoring"/>, the current offset is the end of the batch
        /// (a negative offset leaves it unchanged).
        /// </summary>
        internal void OnBatch(string storeName, TopicPartition topicPartition, long batchEndOffset)
        {
            if (!CanTrack(storeName, topicPartition))
                return;

            lock (entriesLock)
            {
                if (!TryGetPending(storeName, topicPartition, out var entry))
                    return;

                entry.Status = RestorationStatus.Restoring;
                if (batchEndOffset >= 0)
                    entry.CurrentOffset = batchEndOffset;
                entry.LastProgressMs = MonotonicClock.CurrentMs;
            }
        }

        /// <summary>
        /// The restoration is complete: <see cref="RestorationStatus.Restored"/>.
        /// </summary>
        internal void OnEnd(string storeName, TopicPartition topicPartition)
        {
            if (!CanTrack(storeName, topicPartition))
                return;

            lock (entriesLock)
            {
                if (!TryGetPending(storeName, topicPartition, out var entry))
                    return;

                entry.Status = RestorationStatus.Restored;
                entry.LastProgressMs = MonotonicClock.CurrentMs;
            }
        }

        /// <summary>
        /// Unregisters a partition on behalf of <paramref name="owner"/>. The call is ignored if the entry belongs to another owner:
        /// a late cancellation of the previous owner must not alter the entry of the thread the partition was reassigned to.
        /// A <see cref="RestorationStatus.NotStarted"/> or <see cref="RestorationStatus.Restoring"/> entry becomes
        /// <see cref="RestorationStatus.Cancelled"/>, a <see cref="RestorationStatus.Restored"/> entry is removed,
        /// a <see cref="RestorationStatus.Failed"/> or <see cref="RestorationStatus.Cancelled"/> entry is kept.
        /// </summary>
        internal void Cancel(string owner, string storeName, TopicPartition topicPartition)
        {
            if (!CanTrack(storeName, topicPartition))
                return;

            lock (entriesLock)
            {
                var key = (storeName, topicPartition);
                if (entries.TryGetValue(key, out var entry)
                    && string.Equals(entry.Owner, owner)
                    && ApplyCancel(entry, MonotonicClock.CurrentMs))
                    entries.Remove(key);
            }
        }

        /// <summary>
        /// Same as <see cref="Cancel"/> for every entry of <paramref name="owner"/>.
        /// </summary>
        internal void CancelAll(string owner)
        {
            lock (entriesLock)
            {
                var nowMs = MonotonicClock.CurrentMs;
                var removed = new List<(string store, TopicPartition tp)>();
                foreach (var pair in entries)
                {
                    if (string.Equals(pair.Value.Owner, owner) && ApplyCancel(pair.Value, nowMs))
                        removed.Add(pair.Key);
                }

                // the registry cannot be modified while it is enumerated (netstandard2.0)
                foreach (var key in removed)
                    entries.Remove(key);
            }
        }

        /// <summary>
        /// Marks as <see cref="RestorationStatus.Failed"/> the <see cref="RestorationStatus.NotStarted"/> and
        /// <see cref="RestorationStatus.Restoring"/> entries of <paramref name="owner"/>, only those of
        /// <paramref name="storeName"/> if it is provided. The other entries are left unchanged.
        /// </summary>
        internal void Fail(string owner, string storeName = null)
        {
            lock (entriesLock)
            {
                var nowMs = MonotonicClock.CurrentMs;
                foreach (var pair in entries)
                {
                    var entry = pair.Value;
                    if (string.Equals(entry.Owner, owner)
                        && (storeName == null || pair.Key.store == storeName)
                        && (entry.Status == RestorationStatus.NotStarted || entry.Status == RestorationStatus.Restoring))
                    {
                        entry.Status = RestorationStatus.Failed;
                        entry.LastProgressMs = nowMs;
                    }
                }
            }
        }

        /// <summary>
        /// Immutable copy of the entries, sorted by store name, topic then partition.
        /// </summary>
        /// <param name="nowMs">Current value of the monotonic clock, see <see cref="MonotonicClock.CurrentMs"/>.</param>
        internal IReadOnlyList<RestorationInfo> Snapshot(long nowMs)
        {
            List<RestorationInfo> infos;
            lock (entriesLock)
            {
                infos = new List<RestorationInfo>(entries.Count);
                foreach (var pair in entries)
                {
                    var entry = pair.Value;
                    infos.Add(new RestorationInfo(
                        pair.Key.store,
                        pair.Key.tp,
                        entry.Owner,
                        entry.Status,
                        entry.CurrentOffset,
                        entry.EndOffset,
                        StatusMapping.Elapsed(nowMs, entry.LastProgressMs)));
                }
            }

            infos.Sort(CompareByStoreThenPartition);
            return new ReadOnlyCollection<RestorationInfo>(infos);
        }

        private static bool CanTrack(string storeName, TopicPartition topicPartition)
            => storeName != null && topicPartition != null;

        // negative values are not offsets (Offset.Beginning, Offset.End, Offset.Unset)
        private static long? KnownOffset(long offset)
            => offset >= 0 ? offset : (long?)null;

        // the lock must be held. Only a registered entry that is NotStarted or Restoring can be updated by a restoration event:
        // a late event must neither create an entry nor revive a finished one (a new restoration always registers again)
        private bool TryGetPending(string storeName, TopicPartition topicPartition, out Entry entry)
            => entries.TryGetValue((storeName, topicPartition), out entry)
               && (entry.Status == RestorationStatus.NotStarted || entry.Status == RestorationStatus.Restoring);

        // returns true if the entry must be removed from the registry
        private static bool ApplyCancel(Entry entry, long nowMs)
        {
            switch (entry.Status)
            {
                case RestorationStatus.NotStarted:
                case RestorationStatus.Restoring:
                    entry.Status = RestorationStatus.Cancelled;
                    entry.LastProgressMs = nowMs;
                    return false;
                case RestorationStatus.Restored:
                    return true;
                default:
                    return false;
            }
        }

        private static int CompareByStoreThenPartition(RestorationInfo x, RestorationInfo y)
        {
            var byStore = string.Compare(x.StoreName, y.StoreName, StringComparison.Ordinal);
            if (byStore != 0)
                return byStore;

            var byTopic = string.Compare(x.TopicPartition.Topic, y.TopicPartition.Topic, StringComparison.Ordinal);
            return byTopic != 0
                ? byTopic
                : x.TopicPartition.Partition.Value.CompareTo(y.TopicPartition.Partition.Value);
        }
    }
}
