using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using NUnit.Framework;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.Processors.Internal;

namespace Streamiz.Kafka.Net.Tests.Private
{
    public class RestorationTrackerTests
    {
        private static readonly TopicPartition Tp0 = new("changelog", 0);
        private static readonly TopicPartition Tp1 = new("changelog", 1);

        private static IReadOnlyList<RestorationInfo> Snapshot(RestorationTracker tracker)
            => tracker.Snapshot(MonotonicClock.CurrentMs);

        private static RestorationInfo Single(RestorationTracker tracker)
            => Snapshot(tracker).Single();

        private static RestorationInfo Find(RestorationTracker tracker, string store, TopicPartition tp = null)
            => Snapshot(tracker).SingleOrDefault(r => r.StoreName == store && r.TopicPartition.Equals(tp ?? Tp0));

        private static RestorationStatus? StatusOf(RestorationTracker tracker, string store, TopicPartition tp = null)
            => Find(tracker, store, tp)?.Status;

        // puts a partition in the given status using only the tracker methods
        private static void Seed(RestorationTracker tracker, string owner, string store, RestorationStatus status, TopicPartition tp = null)
        {
            tp ??= Tp0;
            tracker.Register(owner, store, tp);
            switch (status)
            {
                case RestorationStatus.Restoring:
                    tracker.OnStart(store, tp, 5, 20);
                    break;
                case RestorationStatus.Restored:
                    tracker.OnStart(store, tp, 5, 20);
                    tracker.OnEnd(store, tp);
                    break;
                case RestorationStatus.Failed:
                    tracker.Fail(owner, store);
                    break;
                case RestorationStatus.Cancelled:
                    tracker.Cancel(owner, store, tp);
                    break;
            }
        }

        [Test]
        public void RegisterCreatesNotStartedEntryWithUnknownOffsets()
        {
            var tracker = new RestorationTracker();

            tracker.Register("t0", "s", Tp0);

            var info = Single(tracker);
            Assert.AreEqual("s", info.StoreName);
            Assert.AreEqual(Tp0, info.TopicPartition);
            Assert.AreEqual("t0", info.ThreadName);
            Assert.AreEqual(RestorationStatus.NotStarted, info.Status);
            Assert.IsNull(info.CurrentOffset);
            Assert.IsNull(info.EndOffset);
            Assert.IsNull(info.RemainingRecords);
        }

        [Test]
        public void OnStartSetsRestoringAndOffsets()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);

            tracker.OnStart("s", Tp0, 5, 20);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.Restoring, info.Status);
            Assert.AreEqual("t0", info.ThreadName);
            Assert.AreEqual(5L, info.CurrentOffset);
            Assert.AreEqual(20L, info.EndOffset);
            Assert.AreEqual(14L, info.RemainingRecords);
        }

        [Test]
        public void OnStartWithBeginningOffsetAndUnknownEnd()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);

            tracker.OnStart("s", Tp0, -2, -2);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.Restoring, info.Status);
            Assert.IsNull(info.CurrentOffset);
            Assert.IsNull(info.EndOffset);
            Assert.IsNull(info.RemainingRecords);
        }

        [Test]
        public void OnBatchUpdatesCurrentOffset()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);
            tracker.OnStart("s", Tp0, 5, 20);

            tracker.OnBatch("s", Tp0, 9);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.Restoring, info.Status);
            Assert.AreEqual(9L, info.CurrentOffset);
            Assert.AreEqual(20L, info.EndOffset);
            Assert.AreEqual(10L, info.RemainingRecords);
        }

        [Test]
        public void OnBatchWithNegativeOffsetKeepsCurrentOffset()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);
            tracker.OnStart("s", Tp0, 5, 20);

            tracker.OnBatch("s", Tp0, -1);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.Restoring, info.Status);
            Assert.AreEqual(5L, info.CurrentOffset);
        }

        [Test]
        public void OnEndMarksRestoredWithZeroRemaining()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);
            tracker.OnStart("s", Tp0, 5, 20);

            tracker.OnEnd("s", Tp0);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.Restored, info.Status);
            Assert.AreEqual(0L, info.RemainingRecords);
        }

        [Test]
        public void EventOnUnknownKeyIsIgnored()
        {
            var tracker = new RestorationTracker();

            tracker.OnStart("started", Tp0, 5, 20);
            tracker.OnBatch("batched", Tp0, 9);
            tracker.OnEnd("ended", Tp0);

            Assert.IsEmpty(Snapshot(tracker));
        }

        [TestCase(RestorationStatus.Restored)]
        [TestCase(RestorationStatus.Cancelled)]
        [TestCase(RestorationStatus.Failed)]
        public void LateEventsDoNotReviveFinishedEntries(RestorationStatus finished)
        {
            var tracker = new RestorationTracker();
            Seed(tracker, "t0", "s", finished);
            var before = Single(tracker);

            tracker.OnStart("s", Tp0, 7, 30);
            tracker.OnBatch("s", Tp0, 12);
            tracker.OnEnd("s", Tp0);

            var after = Single(tracker);
            Assert.AreEqual(finished, after.Status);
            Assert.AreEqual("t0", after.ThreadName);
            Assert.AreEqual(before.CurrentOffset, after.CurrentOffset);
            Assert.AreEqual(before.EndOffset, after.EndOffset);
        }

        [Test]
        public void NullStoreOrPartitionIsIgnored()
        {
            var tracker = new RestorationTracker();

            Assert.DoesNotThrow(() =>
            {
                tracker.Register("t0", null, Tp0);
                tracker.Register("t0", "s", null);
                tracker.Register("t0", null, null);
                tracker.OnStart(null, Tp0, 5, 20);
                tracker.OnStart("s", null, 5, 20);
                tracker.OnBatch(null, Tp0, 9);
                tracker.OnBatch("s", null, 9);
                tracker.OnEnd(null, Tp0);
                tracker.OnEnd("s", null);
                tracker.Cancel("t0", null, Tp0);
                tracker.Cancel("t0", "s", null);
                tracker.CancelAll(null);
                tracker.Fail(null);
                tracker.Fail("t0", null);
            });

            Assert.IsEmpty(Snapshot(tracker));
        }

        [Test]
        public void CancelMovesPendingToCancelledAndRemovesRestored()
        {
            var tracker = new RestorationTracker();
            Seed(tracker, "t0", "not-started", RestorationStatus.NotStarted);
            Seed(tracker, "t0", "restoring", RestorationStatus.Restoring);
            Seed(tracker, "t0", "restored", RestorationStatus.Restored);

            tracker.Cancel("t0", "not-started", Tp0);
            tracker.Cancel("t0", "restoring", Tp0);
            tracker.Cancel("t0", "restored", Tp0);

            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "not-started"));
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "restoring"));
            Assert.IsNull(StatusOf(tracker, "restored"));
            Assert.AreEqual(2, Snapshot(tracker).Count);
        }

        [Test]
        public void CancelKeepsFailedAndCancelled()
        {
            var tracker = new RestorationTracker();
            Seed(tracker, "t0", "failed", RestorationStatus.Failed);
            Seed(tracker, "t0", "cancelled", RestorationStatus.Cancelled);

            tracker.Cancel("t0", "failed", Tp0);
            tracker.Cancel("t0", "cancelled", Tp0);

            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "failed"));
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "cancelled"));
        }

        [Test]
        public void CancelFromAnotherOwnerIsIgnored()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);

            tracker.Cancel("t1", "s", Tp0);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.NotStarted, info.Status);
            Assert.AreEqual("t0", info.ThreadName);
        }

        [Test]
        public void StaleCancelDoesNotAffectNewOwnerAfterReregister()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);
            tracker.Cancel("t0", "s", Tp0);
            tracker.Register("t1", "s", Tp0);

            tracker.Cancel("t0", "s", Tp0);

            var info = Single(tracker);
            Assert.AreEqual(RestorationStatus.NotStarted, info.Status);
            Assert.AreEqual("t1", info.ThreadName);
        }

        [Test]
        public void RegisterReplacesCancelledAndFailedEntries()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "cancelled", Tp0);
            tracker.OnStart("cancelled", Tp0, 5, 20);
            tracker.Cancel("t0", "cancelled", Tp0);
            tracker.Register("t0", "failed", Tp0);
            tracker.OnStart("failed", Tp0, 5, 20);
            tracker.Fail("t0", "failed");
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "cancelled"));
            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "failed"));

            tracker.Register("t1", "cancelled", Tp0);
            tracker.Register("t1", "failed", Tp0);

            foreach (var store in new[] { "cancelled", "failed" })
            {
                var info = Find(tracker, store);
                Assert.AreEqual(RestorationStatus.NotStarted, info.Status, store);
                Assert.AreEqual("t1", info.ThreadName, store);
                Assert.IsNull(info.CurrentOffset, store);
                Assert.IsNull(info.EndOffset, store);
            }
        }

        [Test]
        public void CancelAllOnlyAffectsItsOwner()
        {
            var tracker = new RestorationTracker();
            Seed(tracker, "t0", "t0-not-started", RestorationStatus.NotStarted);
            Seed(tracker, "t0", "t0-restoring", RestorationStatus.Restoring);
            Seed(tracker, "t0", "t0-restored", RestorationStatus.Restored);
            Seed(tracker, "t1", "t1-not-started", RestorationStatus.NotStarted);
            Seed(tracker, "t1", "t1-restoring", RestorationStatus.Restoring);
            Seed(tracker, "t1", "t1-restored", RestorationStatus.Restored);
            tracker.Register(null, "without-owner", Tp0);
            tracker.OnStart("without-owner", Tp0, 5, 20);

            tracker.CancelAll("t0");

            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "t0-not-started"));
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "t0-restoring"));
            Assert.IsNull(StatusOf(tracker, "t0-restored"));
            Assert.AreEqual(RestorationStatus.NotStarted, StatusOf(tracker, "t1-not-started"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "t1-restoring"));
            Assert.AreEqual(RestorationStatus.Restored, StatusOf(tracker, "t1-restored"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "without-owner"));
        }

        [Test]
        public void NullOwnerOnlyTargetsOwnerlessEntries()
        {
            var tracker = new RestorationTracker();
            tracker.Register(null, "ownerless-a", Tp0);
            tracker.OnStart("ownerless-a", Tp0, 5, 20);
            tracker.Register(null, "ownerless-b", Tp0);
            tracker.OnStart("ownerless-b", Tp0, 5, 20);
            tracker.Register(null, "ownerless-c", Tp0);
            tracker.OnStart("ownerless-c", Tp0, 5, 20);
            Seed(tracker, "t0", "owned", RestorationStatus.Restoring);

            tracker.Cancel(null, "ownerless-a", Tp0);
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "ownerless-a"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "ownerless-b"));

            tracker.Fail(null, "ownerless-b");
            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "ownerless-b"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "ownerless-c"));

            tracker.CancelAll(null);
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "ownerless-c"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "owned"));
        }

        [Test]
        public void FailMarksOnlyPendingEntriesOfTheOwner()
        {
            var tracker = new RestorationTracker();
            Seed(tracker, "t0", "t0-not-started", RestorationStatus.NotStarted);
            Seed(tracker, "t0", "t0-restoring", RestorationStatus.Restoring);
            Seed(tracker, "t0", "t0-restored", RestorationStatus.Restored);
            Seed(tracker, "t0", "t0-cancelled", RestorationStatus.Cancelled);
            Seed(tracker, "t1", "t1-not-started", RestorationStatus.NotStarted);
            Seed(tracker, "t1", "t1-restoring", RestorationStatus.Restoring);

            tracker.Fail("t0");

            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "t0-not-started"));
            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "t0-restoring"));
            Assert.AreEqual(RestorationStatus.Restored, StatusOf(tracker, "t0-restored"));
            Assert.AreEqual(RestorationStatus.Cancelled, StatusOf(tracker, "t0-cancelled"));
            Assert.AreEqual(RestorationStatus.NotStarted, StatusOf(tracker, "t1-not-started"));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "t1-restoring"));
        }

        [Test]
        public void FailWithStoreNameTargetsOneStore()
        {
            var tracker = new RestorationTracker();
            var foreignPartition = new TopicPartition("other-changelog", 0);
            Seed(tracker, "t0", "target", RestorationStatus.NotStarted, Tp0);
            Seed(tracker, "t0", "target", RestorationStatus.Restoring, Tp1);
            Seed(tracker, "t1", "target", RestorationStatus.NotStarted, foreignPartition);
            Seed(tracker, "t0", "other", RestorationStatus.Restoring, Tp0);

            tracker.Fail("t0", "target");

            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "target", Tp0));
            Assert.AreEqual(RestorationStatus.Failed, StatusOf(tracker, "target", Tp1));
            Assert.AreEqual(RestorationStatus.NotStarted, StatusOf(tracker, "target", foreignPartition));
            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "other", Tp0));
        }

        [Test]
        public void SnapshotIsSortedAndImmutable()
        {
            var tracker = new RestorationTracker();
            var otherTopic = new TopicPartition("another-changelog", 0);
            tracker.Register("t0", "store-b", Tp1);
            tracker.Register("t0", "store-a", Tp1);
            tracker.Register("t0", "store-b", Tp0);
            tracker.Register("t0", "Store-c", Tp0);
            tracker.Register("t0", "store-a", otherTopic);

            var snapshot = Snapshot(tracker);

            // ordinal comparison: the upper-case "Store-c" comes before the lower-case names
            var expected = new[]
            {
                ("Store-c", "changelog", 0),
                ("store-a", "another-changelog", 0),
                ("store-a", "changelog", 1),
                ("store-b", "changelog", 0),
                ("store-b", "changelog", 1)
            };
            CollectionAssert.AreEqual(
                expected,
                snapshot.Select(r => (r.StoreName, r.TopicPartition.Topic, r.TopicPartition.Partition.Value)).ToArray());
            Assert.IsTrue(((ICollection<RestorationInfo>)snapshot).IsReadOnly);

            var before = Find(tracker, "store-b", Tp0);
            tracker.OnStart("store-b", Tp0, 5, 20);
            tracker.OnBatch("store-b", Tp0, 9);
            tracker.Cancel("t0", "store-a", Tp1);
            tracker.Register("t1", "store-d", Tp0);

            Assert.AreEqual(RestorationStatus.Restoring, StatusOf(tracker, "store-b", Tp0));
            Assert.AreEqual(5, snapshot.Count);
            Assert.AreEqual(RestorationStatus.NotStarted, before.Status);
            Assert.IsNull(before.CurrentOffset);
            Assert.IsNull(before.EndOffset);
        }

        [Test]
        public void SinceLastProgressGrowsWithNowAndResetsOnEvent()
        {
            var tracker = new RestorationTracker();
            tracker.Register("t0", "s", Tp0);
            var farFuture = MonotonicClock.CurrentMs + 60_000;

            var beforeEvent = tracker.Snapshot(farFuture).Single().SinceLastProgress;

            Assert.GreaterOrEqual(beforeEvent, TimeSpan.FromSeconds(60));

            // the clock must have ticked, otherwise the event could be stamped with the same millisecond as the registration
            var registeredAt = MonotonicClock.CurrentMs;
            SpinWait.SpinUntil(() => MonotonicClock.CurrentMs > registeredAt + 1);
            tracker.OnBatch("s", Tp0, 9);

            Assert.Less(tracker.Snapshot(farFuture).Single().SinceLastProgress, beforeEvent);
            Assert.Less(Single(tracker).SinceLastProgress, TimeSpan.FromSeconds(5));
            Assert.AreEqual(TimeSpan.Zero, tracker.Snapshot(0).Single().SinceLastProgress);
        }

        [Test]
        public void ConcurrentWritersAndSnapshotReaderDoNotThrow()
        {
            const int writerCount = 4;
            const int batchCount = 200;
            const long endOffset = batchCount + 1;
            var tracker = new RestorationTracker();
            using var startGate = new ManualResetEventSlim(false);
            using var stopReader = new CancellationTokenSource();

            var reader = Task.Run(() =>
            {
                startGate.Wait();
                do
                {
                    foreach (var info in tracker.Snapshot(MonotonicClock.CurrentMs))
                    {
                        // every entry is read atomically: no half-applied start event
                        if (info.Status == RestorationStatus.NotStarted)
                            Assert.IsNull(info.EndOffset);
                        else if (info.Status == RestorationStatus.Restoring)
                            Assert.AreEqual(endOffset, info.EndOffset);
                    }
                } while (!stopReader.IsCancellationRequested);
            });

            var writers = Enumerable.Range(0, writerCount).Select(i => Task.Run(() =>
            {
                var store = $"store-{i}";
                startGate.Wait();
                tracker.Register($"t{i}", store, Tp0);
                tracker.OnStart(store, Tp0, 0, endOffset);
                for (var offset = 1; offset <= batchCount; offset++)
                    tracker.OnBatch(store, Tp0, offset);
                tracker.OnEnd(store, Tp0);
            })).ToArray();

            try
            {
                startGate.Set();
                Assert.IsTrue(Task.WaitAll(writers, TimeSpan.FromSeconds(30)), "the writers did not finish in time");
            }
            finally
            {
                stopReader.Cancel();
            }

            Assert.IsTrue(reader.Wait(TimeSpan.FromSeconds(30)), "the reader did not stop in time");

            var final = Snapshot(tracker);
            Assert.AreEqual(writerCount, final.Count);
            Assert.IsTrue(final.All(r => r.Status == RestorationStatus.Restored));
        }

        [Test]
        public void ManagerEventsFeedTheTrackerEvenWithoutStream()
        {
            var manager = new StatestoreRestoreManager(null);
            manager.Tracker.Register("t0", "store", Tp0);

            manager.StatestoreRestoreChange(new StatestoreRestoreManager.StatestoreRestoreStartArgs(Tp0, "store", 5, 20));

            var started = Single(manager.Tracker);
            Assert.AreEqual(RestorationStatus.Restoring, started.Status);
            Assert.AreEqual(5L, started.CurrentOffset);
            Assert.AreEqual(20L, started.EndOffset);

            manager.StatestoreRestoreChange(new StatestoreRestoreManager.StatestoreRestoreBatchArgs(Tp0, "store", 9, 5));

            Assert.AreEqual(9L, Single(manager.Tracker).CurrentOffset);

            manager.StatestoreRestoreChange(new StatestoreRestoreManager.StatestoreRestoreEndArgs(Tp0, "store", 15));

            Assert.AreEqual(RestorationStatus.Restored, Single(manager.Tracker).Status);
        }
    }
}
