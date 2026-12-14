using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Confluent.Kafka;
using NUnit.Framework;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.Processors.Internal;
using ThreadState = Streamiz.Kafka.Net.Processors.ThreadState;

namespace Streamiz.Kafka.Net.Tests.Private
{
    public class StatusTypesTests
    {
        // every state declared as a public static field: a state added later without a mapping fails the tests below
        private static readonly ThreadState[] InternalStreamThreadStates = DeclaredStates<ThreadState>();

        private static readonly GlobalThreadState[] InternalGlobalThreadStates = DeclaredStates<GlobalThreadState>();

        private static T[] DeclaredStates<T>() where T : class
            => typeof(T)
                .GetFields(BindingFlags.Public | BindingFlags.Static)
                .Where(f => f.FieldType == typeof(T))
                .Select(f => (T)f.GetValue(null))
                .ToArray();

        private static StreamThreadStatus ThreadStatus(string name, StreamThreadState state)
            => new(name, state, TimeSpan.Zero, null, TimeSpan.Zero);

        private static RestorationInfo RestorationOf(RestorationStatus status, long? current = null, long? end = null)
            => new("store", new TopicPartition("topic", 0), "thread-1", status, current, end, TimeSpan.Zero);

        [Test]
        public void StreamThreadStateMatchesInternalStates()
        {
            Assert.AreEqual(Enum.GetValues(typeof(StreamThreadState)).Length, InternalStreamThreadStates.Length);

            foreach (var s in InternalStreamThreadStates)
            {
                Assert.AreEqual(s.Ordinal, (int)StatusMapping.ToPublic(s), s.Name);
                StringAssert.AreEqualIgnoringCase(s.Name.Replace("_", ""), StatusMapping.ToPublic(s).ToString(), s.Name);
            }
        }

        [Test]
        public void GlobalStreamThreadStateMatchesInternalStates()
        {
            Assert.AreEqual(Enum.GetValues(typeof(GlobalStreamThreadState)).Length, InternalGlobalThreadStates.Length);

            foreach (var s in InternalGlobalThreadStates)
            {
                Assert.AreEqual(s.Ordinal, (int)StatusMapping.ToPublic(s), s.Name);
                StringAssert.AreEqualIgnoringCase(s.Name.Replace("_", ""), StatusMapping.ToPublic(s).ToString(), s.Name);
            }
        }

        [Test]
        public void ElapsedIsClampedToZero()
        {
            Assert.AreEqual(TimeSpan.FromMilliseconds(6), StatusMapping.Elapsed(10, 4));
            Assert.AreEqual(TimeSpan.Zero, StatusMapping.Elapsed(4, 10));
        }

        [TestCase(RestorationStatus.Restored, 3L, 10L, 0L)]
        [TestCase(RestorationStatus.Restoring, 3L, null, null)]
        [TestCase(RestorationStatus.Restoring, null, 10L, 10L)]
        [TestCase(RestorationStatus.Restoring, 4L, 10L, 5L)]
        [TestCase(RestorationStatus.Restoring, 9L, 10L, 0L)]
        [TestCase(RestorationStatus.Restoring, 12L, 10L, 0L)]
        [TestCase(RestorationStatus.Restoring, 8L, 10L, 1L)]
        [TestCase(RestorationStatus.Restoring, 0L, 1L, 0L)]
        [TestCase(RestorationStatus.Restoring, null, 1L, 1L)]
        [TestCase(RestorationStatus.Restoring, null, 0L, 0L)]
        public void RemainingRecordsIsAnUpperBound(RestorationStatus status, long? current, long? end, long? expected)
        {
            var info = RestorationOf(status, current, end);

            Assert.AreEqual(expected, info.RemainingRecords);
        }

        [Test]
        public void AliveStreamThreadsExcludesDeadAndPendingShutdown()
        {
            var threads = new List<StreamThreadStatus>
            {
                ThreadStatus("thread-1", StreamThreadState.Created),
                ThreadStatus("thread-2", StreamThreadState.Starting),
                ThreadStatus("thread-3", StreamThreadState.Running),
                ThreadStatus("thread-4", StreamThreadState.PartitionsAssigned),
                ThreadStatus("thread-5", StreamThreadState.PendingShutdown),
                ThreadStatus("thread-6", StreamThreadState.Dead)
            };

            var status = new KafkaStreamStatus(KafkaStream.State.RUNNING, threads, null, 6, null);

            Assert.AreEqual(4, status.AliveStreamThreads);
            Assert.AreEqual(6, status.ExpectedStreamThreads);
        }

        [TestCase(RestorationStatus.NotStarted, false)]
        [TestCase(RestorationStatus.Restoring, false)]
        [TestCase(RestorationStatus.Failed, false)]
        [TestCase(RestorationStatus.Restored, true)]
        [TestCase(RestorationStatus.Cancelled, true)]
        public void AreStoresRestoredIsFalseOnlyForNotStartedRestoringOrFailed(RestorationStatus restorationStatus, bool expected)
        {
            var status = new KafkaStreamStatus(
                KafkaStream.State.RUNNING,
                null,
                null,
                0,
                new List<RestorationInfo> { RestorationOf(restorationStatus) });

            Assert.AreEqual(expected, status.AreStoresRestored);
        }

        [Test]
        public void AreStoresRestoredIsFalseAsSoonAsOneRestorationBlocks()
        {
            var restorations = new List<RestorationInfo>
            {
                RestorationOf(RestorationStatus.Restored),
                RestorationOf(RestorationStatus.Restoring, 4L, 10L),
                RestorationOf(RestorationStatus.Cancelled)
            };

            var status = new KafkaStreamStatus(KafkaStream.State.REBALANCING, null, null, 0, restorations);

            Assert.IsFalse(status.AreStoresRestored);
        }

        [Test]
        public void StatusWithoutThreadsOrRestorationsIsHealthyByDefault()
        {
            var status = new KafkaStreamStatus(KafkaStream.State.RUNNING, null, null, 0, null);

            Assert.IsNull(status.GlobalThread);
            Assert.AreEqual(0, status.ExpectedStreamThreads);
            Assert.AreEqual(0, status.AliveStreamThreads);
            Assert.IsNotNull(status.StreamThreads);
            Assert.IsEmpty(status.StreamThreads);
            Assert.IsNotNull(status.Restorations);
            Assert.IsEmpty(status.Restorations);
            Assert.IsTrue(status.AreStoresRestored);
        }

        [Test]
        public void ListsAreDefensiveReadOnlyCopies()
        {
            var threads = new List<StreamThreadStatus> { ThreadStatus("thread-1", StreamThreadState.Running) };
            var restorations = new List<RestorationInfo> { RestorationOf(RestorationStatus.Restoring, 4L, 10L) };

            var status = new KafkaStreamStatus(KafkaStream.State.RUNNING, threads, null, 1, restorations);
            threads.Add(ThreadStatus("thread-2", StreamThreadState.Dead));
            restorations.Clear();

            Assert.AreEqual(1, status.StreamThreads.Count);
            Assert.AreEqual(1, status.Restorations.Count);
            Assert.IsTrue(((ICollection<StreamThreadStatus>)status.StreamThreads).IsReadOnly);
            Assert.IsTrue(((ICollection<RestorationInfo>)status.Restorations).IsReadOnly);
        }
    }
}
