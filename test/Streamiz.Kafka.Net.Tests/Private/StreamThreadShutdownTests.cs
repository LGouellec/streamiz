using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Moq;
using NUnit.Framework;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.Errors;
using Streamiz.Kafka.Net.Metrics;
using Streamiz.Kafka.Net.Mock.Sync;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.Processors.Internal;
using Streamiz.Kafka.Net.Processors.Public;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Tests.Helpers;
using ThreadState = Streamiz.Kafka.Net.Processors.ThreadState;

namespace Streamiz.Kafka.Net.Tests.Private
{
    /// <summary>
    /// Tests for https://github.com/LGouellec/streamiz/issues/480 :
    /// a stream thread stuck in PENDING_SHUTDOWN must not leave the client RUNNING forever.
    /// </summary>
    public class StreamThreadShutdownTests
    {
        internal class ShutdownControl
        {
            public readonly ManualResetEventSlim CloseEntered = new(false);
            public readonly ManualResetEventSlim ReleaseClose = new(false);
        }

        // Processor failing on each record and blocking on close until released
        private class FailingAndBlockingProcessor : Streamiz.Kafka.Net.Processors.Public.IProcessor<string, string>
        {
            private readonly ShutdownControl control;

            public FailingAndBlockingProcessor()
            {
            }

            public FailingAndBlockingProcessor(ShutdownControl control)
            {
                this.control = control;
            }

            public void Init(ProcessorContext<string, string> context)
            {
            }

            public void Process(Record<string, string> record)
                => throw new InvalidOperationException("boom");

            public void Close()
            {
                control.CloseEntered.Set();
                control.ReleaseClose.Wait();
            }
        }

        // Processor failing on close, so the close of the task manager throws
        private class ThrowingOnCloseProcessor : Streamiz.Kafka.Net.Processors.Public.IProcessor<string, string>
        {
            public void Init(ProcessorContext<string, string> context)
            {
            }

            public void Process(Record<string, string> record)
            {
            }

            public void Close()
                => throw new InvalidOperationException("close fails");
        }

        internal static Topology BuildTopology(ShutdownControl control)
        {
            var builder = new StreamBuilder();
            builder.Stream<string, string>("topic")
                .Process(ProcessorBuilder
                    .New<string, string>()
                    .Processor<FailingAndBlockingProcessor>(control)
                    .Build());
            return builder.Build();
        }

        internal static StreamConfig<StringSerDes, StringSerDes> BuildConfig(TimeSpan shutdownTimeout)
        {
            var config = new StreamConfig<StringSerDes, StringSerDes>();
            config.ApplicationId = "test-shutdown-" + Guid.NewGuid();
            config.BootstrapServers = "127.0.0.1";
            config.PollMs = 10;
            config.InnerExceptionHandler = _ => ExceptionHandlerResponse.FAIL;
            config.StreamThreadShutdownTimeout = shutdownTimeout;
            return config;
        }

        internal static void Produce(SyncKafkaSupplier supplier, IStreamConfig config)
        {
            var serdes = new StringSerDes();
            var producer = supplier.GetProducer(config.ToProducerConfig());
            producer.Produce("topic", new Message<byte[], byte[]>
            {
                Key = serdes.Serialize("key1", new SerializationContext()),
                Value = serdes.Serialize("value1", new SerializationContext())
            });
        }

        private static StreamThread CreateThread(Topology topology, IStreamConfig config, SyncKafkaSupplier supplier,
            StatestoreRestoreManager manager = null)
            => StreamThread.Create(
                "thread-0", Guid.NewGuid(), "c0",
                topology.Builder, new StreamMetricsRegistry(), config,
                supplier, supplier.GetAdmin(config.ToAdminConfig("admin")),
                manager ?? new StatestoreRestoreManager(null),
                0) as StreamThread;

        [Test]
        public void DefaultStreamThreadShutdownTimeout()
        {
            var config = new StreamConfig();
            Assert.AreEqual(TimeSpan.FromSeconds(60), config.StreamThreadShutdownTimeout);
        }

        [Test]
        public async Task ClientGoesToErrorBeforeTheBlockingCloseOfAFailedThread()
        {
            var control = new ShutdownControl();
            // infinite timeout : the close stays blocked until the test release it
            var config = BuildConfig(TimeSpan.Zero);
            var supplier = new SyncKafkaSupplier();
            var states = new List<KafkaStream.State>();

            var stream = new KafkaStream(BuildTopology(control), config, supplier);
            stream.StateChanged += (_, n) =>
            {
                lock (states)
                    states.Add(n);
            };

            try
            {
                await stream.StartAsync();
                AssertExtensions.WaitUntil(() => stream.StreamState == KafkaStream.State.RUNNING,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

                Produce(supplier, config);

                // the client is in ERROR while the thread is stuck in its close (PENDING_SHUTDOWN)
                AssertExtensions.WaitUntil(() => stream.StreamState == KafkaStream.State.ERROR,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));
                Assert.AreEqual(KafkaStream.State.ERROR, stream.StreamState);
                Assert.IsTrue(control.CloseEntered.Wait(TimeSpan.FromSeconds(10)));
                Assert.IsFalse(control.ReleaseClose.IsSet);
            }
            finally
            {
                control.ReleaseClose.Set();
                stream.Dispose();
            }

            lock (states)
                Assert.AreEqual(KafkaStream.State.NOT_RUNNING, states.Last());
        }

        [Test]
        public void FailedThreadReachesDeadWhenAShutdownStepTimesOut()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromMilliseconds(500));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();
            var states = new List<ThreadState>();

            var thread = CreateThread(BuildTopology(control), config, supplier);
            thread.StateChanged += (_, _, n) =>
            {
                lock (states)
                    states.Add((ThreadState)n);
            };

            try
            {
                thread.Start(source.Token);
                Produce(supplier, config);

                AssertExtensions.WaitUntil(() => thread.State == ThreadState.DEAD,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

                Assert.AreEqual(ThreadState.DEAD, thread.State);
                Assert.IsTrue(thread.IsFailed);
                // the close of the task manager is still blocked, but the thread is DEAD
                Assert.IsTrue(control.CloseEntered.IsSet);
                Assert.IsFalse(control.ReleaseClose.IsSet);
                lock (states)
                {
                    Assert.Contains(ThreadState.PENDING_SHUTDOWN, states);
                    Assert.AreEqual(ThreadState.DEAD, states.Last());
                }
            }
            finally
            {
                control.ReleaseClose.Set();
                source.Cancel();
                thread.Dispose();
            }
        }

        [Test]
        public void ThreadStoppedByCancellationIsNotFailed()
        {
            var control = new ShutdownControl();
            control.ReleaseClose.Set();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();

            var thread = CreateThread(BuildTopology(control), config, supplier);
            thread.Start(source.Token);
            AssertExtensions.WaitUntil(() => thread.State == ThreadState.RUNNING,
                TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

            source.Cancel();
            thread.Dispose();

            Assert.AreEqual(ThreadState.DEAD, thread.State);
            Assert.IsFalse(thread.IsFailed);
        }

        [Test]
        public void FailedThreadMarksItsPendingRestorationsAsFailed()
        {
            var control = new ShutdownControl();
            control.ReleaseClose.Set();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();
            var manager = new StatestoreRestoreManager(null);
            manager.Tracker.Register("thread-0", "seeded-store", new TopicPartition("seeded-changelog", 0));

            var thread = CreateThread(BuildTopology(control), config, supplier, manager);

            try
            {
                thread.Start(source.Token);
                Produce(supplier, config);

                AssertExtensions.WaitUntil(() => thread.State == ThreadState.DEAD,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

                Assert.AreEqual(ThreadState.DEAD, thread.State);
                Assert.AreEqual(RestorationStatus.Failed,
                    manager.Tracker.Snapshot(MonotonicClock.CurrentMs).Single().Status);
            }
            finally
            {
                source.Cancel();
                thread.Dispose();
            }
        }

        [Test]
        public void FailedThreadReportsItsRestorationsAsFailedWhenPendingShutdownIsReported()
        {
            var control = new ShutdownControl();
            control.ReleaseClose.Set();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();
            var manager = new StatestoreRestoreManager(null);
            manager.Tracker.Register("thread-0", "seeded-store", new TopicPartition("seeded-changelog", 0));
            var statusesWhenPendingShutdown = new List<RestorationStatus>();

            var thread = CreateThread(BuildTopology(control), config, supplier, manager);
            thread.StateChanged += (_, _, n) =>
            {
                if ((ThreadState)n == ThreadState.PENDING_SHUTDOWN)
                {
                    var statuses = manager.Tracker.Snapshot(MonotonicClock.CurrentMs).Select(r => r.Status);
                    lock (statusesWhenPendingShutdown)
                        statusesWhenPendingShutdown.AddRange(statuses);
                }
            };

            try
            {
                thread.Start(source.Token);
                Produce(supplier, config);

                AssertExtensions.WaitUntil(() => thread.State == ThreadState.DEAD,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

                Assert.AreEqual(ThreadState.DEAD, thread.State);
                lock (statusesWhenPendingShutdown)
                    Assert.AreEqual(new List<RestorationStatus> { RestorationStatus.Failed }, statusesWhenPendingShutdown);
            }
            finally
            {
                source.Cancel();
                thread.Dispose();
            }
        }

        [Test]
        public void ThreadStoppedByCancellationMarksItsPendingRestorationsAsCancelled()
        {
            var control = new ShutdownControl();
            control.ReleaseClose.Set();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();
            var manager = new StatestoreRestoreManager(null);
            manager.Tracker.Register("thread-0", "seeded-store", new TopicPartition("seeded-changelog", 0));

            var thread = CreateThread(BuildTopology(control), config, supplier, manager);
            thread.Start(source.Token);
            AssertExtensions.WaitUntil(() => thread.State == ThreadState.RUNNING,
                TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

            source.Cancel();
            thread.Dispose();

            Assert.AreEqual(RestorationStatus.Cancelled,
                manager.Tracker.Snapshot(MonotonicClock.CurrentMs).Single().Status);
            Assert.IsFalse(thread.IsFailed);
        }

        [Test]
        public void ThreadWhoseTaskManagerFailsToCloseStillCancelsItsPendingRestorations()
        {
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();
            var manager = new StatestoreRestoreManager(null);
            manager.Tracker.Register("thread-0", "seeded-store", new TopicPartition("seeded-changelog", 0));

            var builder = new StreamBuilder();
            builder.Stream<string, string>("topic")
                .Process(ProcessorBuilder
                    .New<string, string>()
                    .Processor<ThrowingOnCloseProcessor>()
                    .Build());

            var thread = CreateThread(builder.Build(), config, supplier, manager);
            thread.Start(source.Token);
            AssertExtensions.WaitUntil(() => thread.State == ThreadState.RUNNING,
                TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));
            Assert.AreEqual(ThreadState.RUNNING, thread.State);

            source.Cancel();
            thread.Dispose();

            Assert.AreEqual(ThreadState.DEAD, thread.State);
            Assert.AreEqual(RestorationStatus.Cancelled,
                manager.Tracker.Snapshot(MonotonicClock.CurrentMs).Single().Status);
        }

        [Test]
        public void GlobalStreamThreadGoesToDeadWhenPollingFails()
        {
            var globalConsumerMock = new Mock<IConsumer<byte[], byte[]>>();
            var globalStateMaintainerMock = new Mock<IGlobalStateMaintainer>();
            var streamConfigMock = new Mock<IStreamConfig>();
            streamConfigMock.Setup(x => x.PollMs).Returns(1);
            streamConfigMock.Setup(x => x.CommitIntervalMs).Returns(1);
            streamConfigMock.Setup(x => x.MaxPollRecords).Returns(10);
            globalStateMaintainerMock.Setup(x => x.Initialize()).Returns(new Dictionary<TopicPartition, long>());
            globalConsumerMock.Setup(x => x.Consume(It.IsAny<TimeSpan>())).Throws(new Exception("boom"));

            var states = new List<GlobalThreadState>();
            var globalStreamThread = new GlobalStreamThread("global", globalConsumerMock.Object,
                streamConfigMock.Object, globalStateMaintainerMock.Object, new StreamMetricsRegistry());
            globalStreamThread.StateChanged += (_, _, n) =>
            {
                lock (states)
                    states.Add((GlobalThreadState)n);
            };

            globalStreamThread.Start();

            AssertExtensions.WaitUntil(() => globalStreamThread.State == GlobalThreadState.DEAD,
                TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

            Assert.AreEqual(GlobalThreadState.DEAD, globalStreamThread.State);
            lock (states)
            {
                Assert.AreEqual(new List<GlobalThreadState>
                {
                    GlobalThreadState.RUNNING,
                    GlobalThreadState.PENDING_SHUTDOWN,
                    GlobalThreadState.DEAD
                }, states);
            }

            globalConsumerMock.Verify(x => x.Close());
            globalStateMaintainerMock.Verify(x => x.Close());

            // closing the client after the failure must not throw
            globalStreamThread.Dispose();
            Assert.AreEqual(GlobalThreadState.DEAD, globalStreamThread.State);
        }

        #region Status

        [Test]
        public void StatusBeforeStartIsCreatedAndNeverPolled()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();

            var thread = CreateThread(BuildTopology(control), config, supplier);

            var status = thread.GetStatus(MonotonicClock.CurrentMs);

            Assert.AreEqual("thread-0", status.Name);
            Assert.AreEqual(StreamThreadState.Created, status.State);
            Assert.IsNull(status.SinceLastPoll);
        }

        [Test]
        public void StatusTracksTheLastStateChange()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();

            var thread = CreateThread(BuildTopology(control), config, supplier);

            // the thread is older than the state change: a timestamp that is not refreshed would give a longer duration
            Thread.Sleep(20);
            long before = MonotonicClock.CurrentMs;
            thread.SetState(ThreadState.STARTING);
            long after = MonotonicClock.CurrentMs;

            var status = thread.GetStatus(after + 5000);

            Assert.AreEqual(StreamThreadState.Starting, status.State);
            Assert.GreaterOrEqual(status.SinceLastStateChange, TimeSpan.FromMilliseconds(5000));
            Assert.LessOrEqual(status.SinceLastStateChange, TimeSpan.FromMilliseconds(5000 + (after - before)));
        }

        [Test]
        public void StatusReportsFirstPollOnceStarted()
        {
            var control = new ShutdownControl();
            control.ReleaseClose.Set();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var source = new CancellationTokenSource();

            var thread = CreateThread(BuildTopology(control), config, supplier);

            try
            {
                thread.Start(source.Token);
                AssertExtensions.WaitUntil(() => thread.GetStatus(MonotonicClock.CurrentMs).SinceLastPoll != null,
                    TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(20));

                Assert.IsNotNull(thread.GetStatus(MonotonicClock.CurrentMs).SinceLastPoll);
                // a clock value older than the poll must not give a negative duration
                Assert.AreEqual(TimeSpan.Zero, thread.GetStatus(0).SinceLastPoll);
            }
            finally
            {
                source.Cancel();
                thread.Dispose();
            }
        }

        [Test]
        public void StatusDurationsAreNeverNegative()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();

            // the clock must be running before the thread is created: with timestamps at 0 a raw subtraction would not give a negative duration
            _ = MonotonicClock.CurrentMs;
            Thread.Sleep(20);
            var thread = CreateThread(BuildTopology(control), config, supplier);

            var status = thread.GetStatus(0);

            Assert.AreEqual(TimeSpan.Zero, status.SinceLastStateChange);
            Assert.AreEqual(TimeSpan.Zero, status.SinceLastCommit);
        }

        [Test]
        public void StatusCountsFromTheCreationOfTheThread()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();

            // the clock must be running before the thread is created: with a creation date at 0 a missing initialisation would not show
            _ = MonotonicClock.CurrentMs;
            Thread.Sleep(20);
            long before = MonotonicClock.CurrentMs;
            var thread = CreateThread(BuildTopology(control), config, supplier);
            long after = MonotonicClock.CurrentMs;

            var status = thread.GetStatus(after + 5000);

            // neither the state nor the commit has ever changed: both durations start at the creation of the thread
            Assert.GreaterOrEqual(status.SinceLastStateChange, TimeSpan.FromMilliseconds(5000));
            Assert.LessOrEqual(status.SinceLastStateChange, TimeSpan.FromMilliseconds(5000 + (after - before)));
            Assert.GreaterOrEqual(status.SinceLastCommit, TimeSpan.FromMilliseconds(5000));
            Assert.LessOrEqual(status.SinceLastCommit, TimeSpan.FromMilliseconds(5000 + (after - before)));
        }

        [Test]
        public void StatusIsAvailableFromAStateChangedHandler()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            StreamThreadStatus captured = null;

            var thread = CreateThread(BuildTopology(control), config, supplier);
            thread.StateChanged += (t, _, _) => captured = ((StreamThread)t).GetStatus(MonotonicClock.CurrentMs);

            var setState = Task.Run(() => thread.SetState(ThreadState.STARTING));

            Assert.IsTrue(setState.Wait(TimeSpan.FromSeconds(5)),
                "SetState did not complete: GetStatus is blocked when it is called from a state changed handler");
            Assert.IsNotNull(captured);
            Assert.AreEqual(StreamThreadState.Starting, captured.State);
        }

        [Test]
        public void StatusIsNotBlockedByABlockingStateChangedHandler()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var entered = new ManualResetEventSlim(false);
            var release = new ManualResetEventSlim(false);

            var thread = CreateThread(BuildTopology(control), config, supplier);
            // the lock is reentrant: only a handler that blocks while ANOTHER thread asks for the status shows
            // whether the event is raised while the state lock is held (the wait is bounded, a failing test must not hang the run)
            thread.StateChanged += (_, _, _) =>
            {
                entered.Set();
                release.Wait(TimeSpan.FromSeconds(30));
            };

            var setState = Task.Run(() => thread.SetState(ThreadState.STARTING));

            try
            {
                Assert.IsTrue(entered.Wait(TimeSpan.FromSeconds(5)), "the state changed handler was not called");

                var getStatus = Task.Run(() => thread.GetStatus(MonotonicClock.CurrentMs));

                Assert.IsTrue(getStatus.Wait(TimeSpan.FromSeconds(5)),
                    "GetStatus did not complete: it is blocked by a state changed handler");
                Assert.AreEqual(StreamThreadState.Starting, getStatus.Result.State);
            }
            finally
            {
                release.Set();
                setState.Wait(TimeSpan.FromSeconds(10));
            }
        }

        [Test]
        public void StatusSinceLastCommitRestartsAfterACommitRound()
        {
            var control = new ShutdownControl();
            var config = BuildConfig(TimeSpan.FromSeconds(10));
            // a null interval runs the commit round as soon as the clock has advanced
            config.CommitIntervalMs = 0;
            var supplier = new SyncKafkaSupplier();

            var thread = CreateThread(BuildTopology(control), config, supplier);
            var probe = MonotonicClock.CurrentMs + 60000;
            var beforeCommit = thread.GetStatus(probe).SinceLastCommit;

            Thread.Sleep(20);
            thread.Commit();

            Assert.Less(thread.GetStatus(probe).SinceLastCommit, beforeCommit);
        }

        #endregion

        #region Restore phase retry

        private static StoreChangelogReader CreateChangelogReader(IConsumer<byte[], byte[]> restoreConsumer)
        {
            var config = new StreamConfig<StringSerDes, StringSerDes>();
            config.ApplicationId = "test-restore-retry";
            return new StoreChangelogReader(config, restoreConsumer, "thread-0",
                new StatestoreRestoreManager(null), new StreamMetricsRegistry())
            {
                QueryWatermarkOffsetsRetryBackoff = TimeSpan.FromMilliseconds(1)
            };
        }

        [Test]
        public void QueryWatermarkOffsetsRetriesRetriableErrors()
        {
            var tp = new TopicPartition("changelog", 0);
            var consumerMock = new Mock<IConsumer<byte[], byte[]>>();
            consumerMock.SetupSequence(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()))
                .Throws(new KafkaException(ErrorCode.NotLeaderForPartition))
                .Throws(new KafkaException(ErrorCode.LeaderNotAvailable))
                .Returns(new WatermarkOffsets(0, 10));

            var reader = CreateChangelogReader(consumerMock.Object);
            var offsets = reader.QueryWatermarkOffsetsWithRetry(tp);

            Assert.AreEqual(10, offsets.High.Value);
            consumerMock.Verify(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()), Times.Exactly(3));
        }

        [Test]
        public void QueryWatermarkOffsetsRetryIsBounded()
        {
            var tp = new TopicPartition("changelog", 0);
            var consumerMock = new Mock<IConsumer<byte[], byte[]>>();
            consumerMock.Setup(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()))
                .Throws(new KafkaException(ErrorCode.NotLeaderForPartition));

            var reader = CreateChangelogReader(consumerMock.Object);
            reader.QueryWatermarkOffsetsMaxAttempts = 3;

            var e = Assert.Throws<KafkaException>(() => reader.QueryWatermarkOffsetsWithRetry(tp));
            Assert.AreEqual(ErrorCode.NotLeaderForPartition, e.Error.Code);
            consumerMock.Verify(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()), Times.Exactly(3));
        }

        [Test]
        public void QueryWatermarkOffsetsDoesNotRetryNonRetriableErrors()
        {
            var tp = new TopicPartition("changelog", 0);
            var consumerMock = new Mock<IConsumer<byte[], byte[]>>();
            consumerMock.Setup(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()))
                .Throws(new KafkaException(ErrorCode.TopicAuthorizationFailed));

            var reader = CreateChangelogReader(consumerMock.Object);

            Assert.Throws<KafkaException>(() => reader.QueryWatermarkOffsetsWithRetry(tp));
            consumerMock.Verify(x => x.QueryWatermarkOffsets(tp, It.IsAny<TimeSpan>()), Times.Once);
        }

        #endregion
    }
}
