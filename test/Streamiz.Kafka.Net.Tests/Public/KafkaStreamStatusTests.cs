using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.Mock.Sync;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.State;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Table;
using Streamiz.Kafka.Net.Tests.Helpers;
using Streamiz.Kafka.Net.Tests.Private;

namespace Streamiz.Kafka.Net.Tests.Public
{
    public class KafkaStreamStatusTests
    {
        private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(10);
        private static readonly TimeSpan WaitStep = TimeSpan.FromMilliseconds(20);

        private static StreamConfig<StringSerDes, StringSerDes> Config(int threads = 1)
        {
            var config = new StreamConfig<StringSerDes, StringSerDes>();
            config.ApplicationId = "status-" + Guid.NewGuid();
            config.BootstrapServers = "127.0.0.1";
            config.PollMs = 10;
            config.NumStreamThreads = threads;
            return config;
        }

        private static Topology StatelessTopology()
        {
            var builder = new StreamBuilder();
            builder.Stream<string, string>("topic").Foreach((k, v, _) => { });
            return builder.Build();
        }

        private static string Describe(KafkaStreamStatus status)
            => $"{status.State}, threads [{string.Join(", ", status.StreamThreads.Select(t => t.State))}], " +
               $"global {status.GlobalThread?.State.ToString() ?? "none"}, " +
               $"restorations [{string.Join(", ", status.Restorations.Select(r => $"{r.StoreName}={r.Status}"))}]";

        // AssertExtensions.WaitUntil gives up silently on timeout: the assertion that follows makes a timeout fail the test.
        // The returned snapshot is the one that satisfied the condition (or the last one on timeout).
        private static KafkaStreamStatus WaitForStatus(KafkaStream stream, string expectation,
            Func<KafkaStreamStatus, bool> condition)
        {
            KafkaStreamStatus status = null;
            AssertExtensions.WaitUntil(() => condition(status = stream.GetStatus()), WaitTimeout, WaitStep);
            Assert.IsTrue(condition(status), $"Timeout while waiting for {expectation}, last status: {Describe(status)}");
            return status;
        }

        private static void WaitFor(Func<bool> condition, string expectation)
        {
            AssertExtensions.WaitUntil(condition, WaitTimeout, WaitStep);
            Assert.IsTrue(condition(), $"Timeout while waiting for {expectation}");
        }

        private static string Sequence(ConcurrentQueue<(string Thread, StreamThreadState Old, StreamThreadState New)> events)
            => string.Join(", ", events.Select(e => $"{e.Old}->{e.New}"));

        [Test]
        public void BeforeStartReportsCreatedThreadsAndNoRestoration()
        {
            var stream = new KafkaStream(StatelessTopology(), Config(2), new SyncKafkaSupplier());

            try
            {
                var status = stream.GetStatus();

                Assert.AreEqual(KafkaStream.State.CREATED, status.State);
                Assert.AreEqual(2, status.StreamThreads.Count);
                Assert.AreEqual(StreamThreadState.Created, status.StreamThreads[0].State);
                Assert.AreEqual(StreamThreadState.Created, status.StreamThreads[1].State);
                StringAssert.EndsWith("-stream-thread-0", status.StreamThreads[0].Name);
                StringAssert.EndsWith("-stream-thread-1", status.StreamThreads[1].Name);
                Assert.IsNull(status.GlobalThread);
                Assert.AreEqual(2, status.ExpectedStreamThreads);
                Assert.AreEqual(2, status.AliveStreamThreads);
                Assert.IsEmpty(status.Restorations);
                Assert.IsTrue(status.AreStoresRestored);
                Assert.IsNull(status.StreamThreads[0].SinceLastPoll);

                // explicit clock: nothing happened during one minute, so the thread was created at least one minute ago
                var later = stream.GetStatus(MonotonicClock.CurrentMs + 60_000);
                Assert.GreaterOrEqual(later.StreamThreads[0].SinceLastStateChange, TimeSpan.FromSeconds(60));
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task RunningClientReportsRunningThreadThatPolls()
        {
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());

            try
            {
                await stream.StartAsync();
                // with the mock, the thread turns Running just before its very first poll: SinceLastPoll is still null in between
                var status = WaitForStatus(stream, "a RUNNING client whose thread has polled",
                    s => s.State == KafkaStream.State.RUNNING && s.StreamThreads[0].SinceLastPoll != null);

                Assert.AreEqual(KafkaStream.State.RUNNING, status.State);
                Assert.AreEqual(1, status.StreamThreads.Count);
                Assert.AreEqual(StreamThreadState.Running, status.StreamThreads[0].State);
                Assert.IsNotNull(status.StreamThreads[0].SinceLastPoll);
                Assert.AreEqual(1, status.ExpectedStreamThreads);
                Assert.AreEqual(1, status.AliveStreamThreads);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task StatefulTopologyReportsRestoredStore()
        {
            var builder = new StreamBuilder();
            builder.Stream<string, string>("test")
                .GroupByKey()
                .Count(InMemory.As<string, long>("store"));
            var stream = new KafkaStream(builder.Build(), Config(), new SyncKafkaSupplier());

            try
            {
                await stream.StartAsync();
                var status = WaitForStatus(stream, "a RUNNING client", s => s.State == KafkaStream.State.RUNNING);

                Assert.AreEqual(KafkaStream.State.RUNNING, status.State);
                var restoration = status.Restorations.Single(r => r.StoreName == "store");
                Assert.AreEqual(RestorationStatus.Restored, restoration.Status);
                Assert.AreEqual(status.StreamThreads[0].Name, restoration.ThreadName);
                Assert.IsTrue(status.AreStoresRestored);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task GlobalOnlyTopologyReportsGlobalThreadAndNoStreamThread()
        {
            var config = Config();
            config.PollMs = 1;
            var builder = new StreamBuilder();
            builder.GlobalTable("test", InMemory.As<string, string>("store"));
            var stream = new KafkaStream(builder.Build(), config, new SyncKafkaSupplier());

            try
            {
                await stream.StartAsync();
                var status = WaitForStatus(stream, "a RUNNING client", s => s.State == KafkaStream.State.RUNNING);

                Assert.AreEqual(KafkaStream.State.RUNNING, status.State);
                Assert.AreEqual(0, status.ExpectedStreamThreads);
                Assert.AreEqual(0, status.AliveStreamThreads);
                Assert.IsEmpty(status.StreamThreads);
                Assert.IsNotNull(status.GlobalThread);
                StringAssert.EndsWith("-GlobalStreamThread", status.GlobalThread.Name);
                Assert.AreEqual(GlobalStreamThreadState.Running, status.GlobalThread.State);

                var restoration = status.Restorations.Single(r => r.StoreName == "store");
                Assert.AreEqual("test", restoration.TopicPartition.Topic);
                Assert.AreEqual(RestorationStatus.Restored, restoration.Status);
                Assert.AreEqual(0, restoration.RemainingRecords);
                Assert.AreEqual(status.GlobalThread.Name, restoration.ThreadName);
                Assert.IsTrue(status.AreStoresRestored);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task StatusAfterDisposeDoesNotThrowAndReportsDeadThreads()
        {
            var stream = new KafkaStream(StatelessTopology(), Config(2), new SyncKafkaSupplier());

            try
            {
                await stream.StartAsync();
                var running = WaitForStatus(stream, "a RUNNING client", s => s.State == KafkaStream.State.RUNNING);
                Assert.AreEqual(KafkaStream.State.RUNNING, running.State);

                stream.Dispose();

                KafkaStreamStatus status = null;
                Assert.DoesNotThrow(() => status = stream.GetStatus());
                Assert.AreEqual(KafkaStream.State.NOT_RUNNING, status.State);
                Assert.AreEqual(2, status.StreamThreads.Count);
                Assert.That(status.StreamThreads.Select(t => t.State), Is.All.EqualTo(StreamThreadState.Dead));
                Assert.AreEqual(2, status.ExpectedStreamThreads);
                Assert.AreEqual(0, status.AliveStreamThreads);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task FailedThreadIsReportedDeadAndClientIsError()
        {
            var control = new StreamThreadShutdownTests.ShutdownControl();
            control.ReleaseClose.Set();
            var config = StreamThreadShutdownTests.BuildConfig(TimeSpan.FromSeconds(10));
            var supplier = new SyncKafkaSupplier();
            var stream = new KafkaStream(StreamThreadShutdownTests.BuildTopology(control), config, supplier);

            try
            {
                await stream.StartAsync();
                var running = WaitForStatus(stream, "a RUNNING client", s => s.State == KafkaStream.State.RUNNING);
                Assert.AreEqual(KafkaStream.State.RUNNING, running.State);

                StreamThreadShutdownTests.Produce(supplier, config);

                WaitForStatus(stream, "a DEAD stream thread", s => s.StreamThreads[0].State == StreamThreadState.Dead);

                // a new snapshot: GetStatus reads the client state before the threads, and the client went to ERROR before the thread died
                var status = stream.GetStatus();

                Assert.AreEqual(StreamThreadState.Dead, status.StreamThreads[0].State);
                Assert.AreEqual(KafkaStream.State.ERROR, status.State);
                Assert.AreEqual(0, status.AliveStreamThreads);
                Assert.AreEqual(1, status.ExpectedStreamThreads);
                Assert.AreEqual(KafkaStream.State.ERROR, stream.GetStatus().State);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task StreamThreadStateChangedIsRaisedForEachTransition()
        {
            // events come from several threads (the one starting the client, the stream thread)
            var events = new ConcurrentQueue<(string Thread, StreamThreadState Old, StreamThreadState New)>();
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());
            stream.StreamThreadStateChanged += (thread, oldState, newState) => events.Enqueue((thread, oldState, newState));

            try
            {
                await stream.StartAsync();
                WaitFor(() => events.Any(e => e.New == StreamThreadState.Running), "an event to Running");

                var first = events.First();
                StringAssert.EndsWith("-stream-thread-0", first.Thread);
                Assert.AreEqual(StreamThreadState.Created, first.Old);
                Assert.AreEqual(StreamThreadState.Starting, first.New);

                stream.Dispose();
                WaitFor(() =>
                {
                    var all = events.ToArray();
                    return all.Length > 0 && all[^1].New == StreamThreadState.Dead;
                }, "a last event to Dead");

                var transitions = events.ToArray();
                Assert.IsTrue(transitions.Any(e => e.New == StreamThreadState.PendingShutdown), Sequence(events));
                // no transition is lost or duplicated: each one starts where the previous one ended
                // (a thread changes its state sequentially; a concurrent caller of SetState would legitimately break this chain, see the ordering note of the event)
                for (int i = 1; i < transitions.Length; i++)
                    Assert.AreEqual(transitions[i - 1].New, transitions[i].Old, Sequence(events));
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task ThrowingStreamThreadStateChangedHandlerIsTolerated()
        {
            var calls = 0;
            var laterTransitions = new ConcurrentQueue<StreamThreadState>();
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());
            stream.StreamThreadStateChanged += (_, _, _) =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException("the handler fails");
            };
            // registered after the failing handler: it must still be called for every transition
            stream.StreamThreadStateChanged += (_, _, newState) => laterTransitions.Enqueue(newState);

            try
            {
                await stream.StartAsync();
                var status = WaitForStatus(stream, "a RUNNING client", s => s.State == KafkaStream.State.RUNNING);

                Assert.AreEqual(KafkaStream.State.RUNNING, status.State);
                Assert.AreEqual(StreamThreadState.Running, status.StreamThreads[0].State);
                // the client turns RUNNING before the thread-level event is raised
                WaitFor(() => laterTransitions.Contains(StreamThreadState.Running),
                    "the handler registered after the failing one to see the Running transition");
                Assert.GreaterOrEqual(Volatile.Read(ref calls), 1);
                Assert.AreEqual(Volatile.Read(ref calls), laterTransitions.Count);
            }
            finally
            {
                stream.Dispose();
            }
        }

        [Test]
        public async Task GetStatusIsNotBlockedByABlockingClientStateChangedHandler()
        {
            using var entered = new ManualResetEventSlim(false);
            using var release = new ManualResetEventSlim(false);
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());
            // the handler runs on the stream thread that makes the client RUNNING, while it holds the lock of the state manager
            stream.StateChanged += (_, newState) =>
            {
                if (newState == KafkaStream.State.RUNNING)
                {
                    entered.Set();
                    release.Wait(TimeSpan.FromSeconds(30));
                }
            };

            try
            {
                await stream.StartAsync();
                Assert.IsTrue(entered.Wait(WaitTimeout), "the StateChanged handler was not called with RUNNING");

                var getStatus = Task.Run(() => stream.GetStatus());
                Assert.IsTrue(getStatus.Wait(TimeSpan.FromSeconds(5)), "GetStatus is blocked by the StateChanged handler");
                Assert.AreEqual(KafkaStream.State.RUNNING, getStatus.Result.State);
            }
            finally
            {
                release.Set();
                stream.Dispose();
            }
        }

        [Test]
        public async Task GetStatusIsNotBlockedByABlockingStreamThreadStateChangedHandler()
        {
            using var entered = new ManualResetEventSlim(false);
            using var release = new ManualResetEventSlim(false);
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());
            // the handler blocks the stream thread that becomes Running; GetStatus is called from another thread, because
            // the stream thread itself could enter again a lock it holds (monitors are re-entrant)
            stream.StreamThreadStateChanged += (_, _, newState) =>
            {
                if (newState == StreamThreadState.Running)
                {
                    entered.Set();
                    release.Wait(TimeSpan.FromSeconds(30));
                }
            };

            try
            {
                await stream.StartAsync();
                Assert.IsTrue(entered.Wait(WaitTimeout), "the StreamThreadStateChanged handler was not called with Running");

                var getStatus = Task.Run(() => stream.GetStatus());
                Assert.IsTrue(getStatus.Wait(TimeSpan.FromSeconds(5)), "GetStatus is blocked by the StreamThreadStateChanged handler");
                Assert.AreEqual(StreamThreadState.Running, getStatus.Result.StreamThreads[0].State);
            }
            finally
            {
                release.Set();
                stream.Dispose();
            }
        }

        [Test]
        public async Task GetStatusIsCallableFromAStreamThreadStateChangedHandler()
        {
            var captured = new ConcurrentQueue<(StreamThreadState NewState, KafkaStreamStatus Status)>();
            var stream = new KafkaStream(StatelessTopology(), Config(), new SyncKafkaSupplier());
            stream.StreamThreadStateChanged += (_, _, newState) => captured.Enqueue((newState, stream.GetStatus()));

            try
            {
                await stream.StartAsync();
                WaitFor(() => captured.Any(c => c.NewState == StreamThreadState.Running), "an event to Running");

                Assert.That(captured.Select(c => c.Status), Is.All.Not.Null);
                var atRunning = captured.First(c => c.NewState == StreamThreadState.Running).Status;
                Assert.AreEqual(StreamThreadState.Running, atRunning.StreamThreads[0].State);
                // the client is notified before the handlers of the event, so it is already RUNNING
                Assert.AreEqual(KafkaStream.State.RUNNING, atRunning.State);
            }
            finally
            {
                stream.Dispose();
            }
        }
    }
}
