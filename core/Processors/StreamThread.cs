using Confluent.Kafka;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.Errors;
using Streamiz.Kafka.Net.Kafka;
using Streamiz.Kafka.Net.Kafka.Internal;
using Streamiz.Kafka.Net.Processors.Internal;
using System;
using System.Collections.Generic;
using System.Threading;
using Microsoft.Extensions.Logging;
using Streamiz.Kafka.Net.Metrics;
using Streamiz.Kafka.Net.Metrics.Internal;

namespace Streamiz.Kafka.Net.Processors
{
    internal class StreamThread : IThread
    {
        #region Static

        //public static string GetTaskProducerClientId(string threadClientId, TaskId taskId)
        //{
        //    return threadClientId + "-" + taskId + "-streamiz-producer";
        //}

        public static string GetThreadProducerClientId(string threadClientId)
        {
            return threadClientId + "-streamiz-producer";
        }

        public static string GetConsumerClientId(string threadClientId)
        {
            return threadClientId + "-streamiz-consumer";
        }

        public static string GetRestoreConsumerClientId(string threadClientId)
        {
            return threadClientId + "-streamiz-restore-consumer";
        }

        // currently admin client is shared among all threads
        public static string GetSharedAdminClientId(string clientId)
        {
            return clientId + "-streamiz-admin";
        }

        internal static IThread Create(string threadId,
            Guid processId,
            string clientId, InternalTopologyBuilder builder,
            StreamMetricsRegistry streamMetricsRegistry, IStreamConfig configuration, IKafkaSupplier kafkaSupplier,
            IAdminClient adminClient,
            StatestoreRestoreManager statestoreRestoreManager,
            int threadInd)
        {
            string logPrefix = $"stream-thread[{threadId}] ";
            var log = Logger.GetLogger(typeof(StreamThread));
            var customerID = $"{clientId}-StreamThread-{threadInd}";

            var restoreConfig = configuration.ToRestoreConsumerConfig(GetRestoreConsumerClientId(customerID));
            var restoreConsumer = kafkaSupplier.GetRestoreConsumer(restoreConfig);

            var storeChangelogReader = new StoreChangelogReader(
                configuration,
                restoreConsumer,
                threadId,
                statestoreRestoreManager,
                streamMetricsRegistry);

            var taskCreator = new TaskCreator(builder, configuration, threadId, kafkaSupplier,
                storeChangelogReader, streamMetricsRegistry);
            
            var producerThread = new StreamsProducer(configuration, threadId, processId, kafkaSupplier, logPrefix);
            
            var manager = new TaskManager(builder, taskCreator, adminClient, storeChangelogReader, producerThread);

            var listener = new StreamsRebalanceListener(manager);

            log.LogInformation("{LogPrefix}Creating consumer client", logPrefix);
            var consumer =
                kafkaSupplier.GetConsumer(
                    configuration.ToConsumerConfig(GetConsumerClientId(customerID)).Wrap(threadId), listener);
            manager.Consumer = consumer;

            var thread = new StreamThread(threadId, customerID, manager, consumer, builder, storeChangelogReader,
                streamMetricsRegistry, configuration);
            listener.Thread = thread;
            listener.ExceptionOnAssignment += thread.ManageExceptionDuringAssignment;

            return thread;
        }

        #endregion

        public ThreadState State { get; private set; }

        private readonly IChangelogReader changelogReader;
        private readonly StreamMetricsRegistry streamMetricsRegistry;
        private readonly IStreamConfig streamConfig;
        private readonly ILogger log = Logger.GetLogger(typeof(StreamThread));
        private readonly Thread thread;
        private readonly IConsumer<byte[], byte[]> consumer;
        private TaskManager Manager { get; }
        private readonly InternalTopologyBuilder builder;
        private readonly TimeSpan consumeTimeout;
        private readonly string threadId;
        private readonly string clientId;
        private readonly string logPrefix;
        private readonly long commitTimeMs = 0;
        private CancellationToken token;
        // lastCommit, lastMetrics, lastSummaryMs and lastPollMs are monotonic clock values (see MonotonicClock), not epoch timestamps
        private long lastCommit = MonotonicClock.CurrentMs;
        private long lastMetrics = MonotonicClock.CurrentMs;
        private long lastSummaryMs;
        private long summaryProcessed;
        private long summaryPunctuated;
        private long summaryComitted;
        private bool restorationInProgress = false;

        private int numIterations = 1;
        private long lastPollMs;
        // status clocks (monotonic clock values) read by GetStatus from another thread: lastStateChangeMs under stateLock, lastPollStatusMs and lastCommit with Interlocked.
        // lastPollMs is not used for that: it starts at 0 and serves the poll interval check of Run(), whereas lastPollStatusMs is -1 until the first poll.
        private long lastPollStatusMs = -1;
        private long lastStateChangeMs = MonotonicClock.CurrentMs;

        private readonly object stateLock = new object();

        private readonly Sensor commitSensor;
        private readonly Sensor pollSensor;
        private readonly Sensor punctuateSensor;
        private readonly Sensor pollRecordsSensor;
        private readonly Sensor pollRatioSensor;
        private readonly Sensor processLatencySensor;
        private readonly Sensor processRecordsSensor;
        private readonly Sensor processRateSensor;
        private readonly Sensor processRatioSensor;
        private readonly Sensor punctuateRatioSensor;
        private readonly Sensor commitRatioSensor;
        private Exception exception;

        public event ThreadStateListener StateChanged;

        private StreamThread(string threadId, string clientId, TaskManager manager, IConsumer<byte[], byte[]> consumer,
            InternalTopologyBuilder builder, IChangelogReader storeChangelogReader,
            StreamMetricsRegistry streamMetricsRegistry, IStreamConfig configuration)
            : this(threadId, clientId, manager, consumer, builder, storeChangelogReader, streamMetricsRegistry,
                TimeSpan.FromMilliseconds(configuration.PollMs), configuration.CommitIntervalMs)
        {
            streamConfig = configuration;
        }

        private StreamThread(string threadId, string clientId, TaskManager manager, IConsumer<byte[], byte[]> consumer,
            InternalTopologyBuilder builder, IChangelogReader storeChangelogReader,
            StreamMetricsRegistry streamMetricsRegistry, TimeSpan timeSpan, long commitInterval)
        {
            this.Manager = manager;
            this.consumer = consumer;
            this.builder = builder;
            consumeTimeout = timeSpan;
            this.threadId = threadId;
            this.clientId = clientId;
            logPrefix = $"stream-thread[{threadId}] ";
            commitTimeMs = commitInterval;
            changelogReader = storeChangelogReader;
            this.streamMetricsRegistry = streamMetricsRegistry;

            thread = new Thread(Run);
            thread.Name = this.threadId;
            Name = this.threadId;

            State = ThreadState.CREATED;

            commitSensor = ThreadMetrics.CommitSensor(threadId, streamMetricsRegistry);
            pollSensor = ThreadMetrics.PollSensor(threadId, streamMetricsRegistry);
            punctuateSensor = ThreadMetrics.PunctuateSensor(threadId, streamMetricsRegistry);
            pollRecordsSensor = ThreadMetrics.PollRecordsSensor(threadId, streamMetricsRegistry);
            pollRatioSensor = ThreadMetrics.PollRatioSensor(threadId, streamMetricsRegistry);
            processLatencySensor = ThreadMetrics.ProcessLatencySensor(threadId, streamMetricsRegistry);
            processRecordsSensor = ThreadMetrics.ProcessRecordsSensor(threadId, streamMetricsRegistry);
            processRateSensor = ThreadMetrics.ProcessRateSensor(threadId, streamMetricsRegistry);
            processRatioSensor = ThreadMetrics.ProcessRatioSensor(threadId, streamMetricsRegistry);
            commitRatioSensor = ThreadMetrics.CommitRatioSensor(threadId, streamMetricsRegistry);
            punctuateRatioSensor = ThreadMetrics.PunctuateRatioSensor(threadId, streamMetricsRegistry);
        }

        #region IThread Impl

        public string Name { get; }

        public bool IsRunning { get; private set; } = false;

        public bool IsDisposable { get; private set; } = false;

        /// <summary>
        /// True if the thread is shutting down (or is shut down) because of an unrecoverable failure,
        /// false if it was requested to stop (client close or cancellation).
        /// </summary>
        public bool IsFailed { get; private set; } = false;

        public int Id => thread.ManagedThreadId;

        public void Dispose() => CloseThread();

        public void Run()
        {
            exception = null;
            lastSummaryMs = MonotonicClock.CurrentMs;
            long totalProcessLatency = 0, totalCommitLatency = 0, totalPunctuateLatency = 0;
            bool failed = false;

            try
            {
                if (IsRunning)
                {
                    while (!token.IsCancellationRequested)
                    {
                        #region Treat Exception

                        /*
                         * exception variable is set in try { ... }catch {..} just after.
                         * TreatException(..) close consumer, taskManager, flush all state stores and return an enumeration (FAIL if thread must stop, CONTINUE if developer want to continue stream processing).
                         * IF response == ExceptionHandlerResponse.FAIL, break infinte thread loop.
                         * ELSE IF response == ExceptionHandlerResponse.CONTINUE, reset exception variable, flush all states, revoked partitions, and re-subscribe source topics to resume processing.
                         * exception behavior is implemented in the begin of infinite loop to be more readable, catch block just setted exception variable and log content to track it.
                        */
                        if (exception != null)
                        {
                            ExceptionHandlerResponse response = TreatException(exception);
                            if (response == ExceptionHandlerResponse.FAIL)
                            {
                                failed = true;
                                break;
                            }
                            if (response == ExceptionHandlerResponse.CONTINUE)
                            {
                                exception = null;
                                HandleInnerException();
                            }
                        }

                        #endregion

                        try
                        {
                            if (!Manager.RebalanceInProgress)
                            {
                                RestorePhase();

                                long now = DateTime.UtcNow.GetMilliseconds();
                                long startMs = MonotonicClock.CurrentMs;
                                IEnumerable<ConsumeResult<byte[], byte[]>> records =
                                    new List<ConsumeResult<byte[], byte[]>>();

                                long pollLatency = ActionHelper.MeasureLatency(() =>
                                {
                                    records = PollRequest(GetTimeout());
                                });
                                pollSensor.Record(pollLatency, now);

                                long n = MonotonicClock.CurrentMs;
                                var count = AddToTasks(records);
                                if (count > 0)
                                {
                                    log.LogDebug($"Add {count} records in tasks in {MonotonicClock.ElapsedSince(n)}ms");
                                    pollRecordsSensor.Record(count, now);
                                }

                                n = MonotonicClock.CurrentMs;
                                int processed = 0, totalProcessed = 0;
                                long timeSinceLastPoll = 0;
                                do
                                {
                                    processed = 0;
                                    now = DateTime.UtcNow.GetMilliseconds();
                                    for (int i = 0; i < numIterations; ++i)
                                    {
                                        long processLatency = 0;

                                        if (!Manager.RebalanceInProgress)
                                            processLatency = ActionHelper.MeasureLatency(() =>
                                            {
                                                processed = Manager.Process(now);
                                            });
                                        else
                                            processed = 0;

                                        totalProcessed += processed;
                                        summaryProcessed += processed;
                                        totalProcessLatency += processLatency;

                                        if (processed == 0)
                                            break;

                                        processLatencySensor.Record((double) processLatency / processed, now);
                                        processRateSensor.Record(processed, now);

                                        // not available now, when the user request a commit, it will commit for the next occurence
                                        //if (processed > 0)
                                        //    manager.MaybeCommitPerUserRequested();
                                        //else
                                        //    break;
                                    }

                                    int punctuated = 0;
                                    var punctuateLatency = ActionHelper.MeasureLatency(() =>
                                    {
                                        punctuated = Manager.Punctuate();
                                    });
                                    totalPunctuateLatency += punctuateLatency;
                                    summaryPunctuated += punctuated;
                                    if (punctuated > 0)
                                    {
                                        punctuateSensor.Record(punctuateLatency / (double) punctuated, now);
                                    }

                                    log.LogDebug($"{punctuated} punctuators ran.");

                                    timeSinceLastPoll = Math.Max(MonotonicClock.ElapsedSince(lastPollMs), 0);

                                    int commited = 0;
                                    long commitLatency = ActionHelper.MeasureLatency(() => commited = Commit());
                                    totalCommitLatency += commitLatency;
                                    if (commited > 0)
                                    {
                                        summaryComitted += commited;
                                        commitSensor.Record(commitLatency / (double) commited, now);
                                        numIterations = numIterations > 1 ? numIterations / 2 : numIterations;
                                    }
                                    else if (timeSinceLastPoll > streamConfig.MaxPollIntervalMs.Value / 2)
                                    {
                                        numIterations = numIterations > 1 ? numIterations / 2 : numIterations;
                                        break;
                                    }
                                    else if (processed > 0)
                                    {
                                        numIterations++;
                                    }
                                } while (processed > 0);

                                if (State == ThreadState.RUNNING)
                                    totalCommitLatency += ActionHelper.MeasureLatency(() => Commit());

                                if (State == ThreadState.PARTITIONS_ASSIGNED)
                                    SetState(ThreadState.RUNNING);

                                now = DateTime.UtcNow.GetMilliseconds();
                                double runOnceLatency = MonotonicClock.ElapsedSince(startMs);

                                if (totalProcessed > 0)
                                    log.LogDebug($"Processing {totalProcessed} records in {MonotonicClock.ElapsedSince(n)}ms");

                                processRecordsSensor.Record(totalProcessed, now);
                                processRatioSensor.Record(totalProcessLatency / runOnceLatency, now);
                                pollRatioSensor.Record(pollLatency / runOnceLatency, now);
                                commitRatioSensor.Record(totalCommitLatency / runOnceLatency, now);
                                punctuateRatioSensor.Record(totalPunctuateLatency / runOnceLatency, now);

                                totalProcessLatency = 0;
                                totalCommitLatency = 0;
                                totalPunctuateLatency = 0;

                                long dt = MonotonicClock.CurrentMs;
                                if (dt - lastMetrics > streamConfig.MetricsIntervalMs)
                                {
                                    MetricUtils.ExportMetrics(streamMetricsRegistry, streamConfig, Name);
                                    lastMetrics = dt;
                                }

                                if (dt - lastSummaryMs > streamConfig.LogProcessingSummary.TotalMilliseconds)
                                {
                                    log.LogInformation(
                                        $"Processed {summaryProcessed} total records, ran {summaryPunctuated} punctuators and committed {summaryComitted} total tasks since the last update");
                                    summaryProcessed = 0;
                                    summaryComitted = 0;
                                    summaryPunctuated = 0;
                                    lastSummaryMs = dt;
                                }
                            }
                            else
                                Thread.Sleep((int) consumeTimeout.TotalMilliseconds);
                        }
                        catch (TaskMigratedException e)
                        {
                            HandleTaskMigrated(e);
                        }
                        catch (KafkaException e)
                        {
                            exception = e;
                            log.LogError(e,
                                "{LogPrefix}Encountered the following unexpected Kafka exception during processing, this usually indicate Streams internal errors:",
                                logPrefix);
                        }
                        catch (Exception e)
                        {
                            exception = e;
                            log.LogError(exception, "{LogPrefix}Encountered the following error during processing:",
                                logPrefix);
                        }
                    }
                }
            }
            catch (Exception e)
            {
                failed = true;
                log.LogError(e, "{LogPrefix}Encountered an unexpected error, the stream thread will shut down:",
                    logPrefix);
            }
            finally
            {
                CompleteShutdown(failed);
            }
        }

        private void RestorePhase()
        {
            if (State == ThreadState.PARTITIONS_ASSIGNED || State == ThreadState.RUNNING && Manager.NeedRestoration())
            {
                log.LogDebug($"{logPrefix} State is {State}, initializing and restoring tasks if necessary");
                restorationInProgress = true;

                if (Manager.TryToCompleteRestoration())
                {
                    restorationInProgress = false;
                    log.LogInformation(
                        $"Restoration took {DateTime.UtcNow.GetMilliseconds() - LastPartitionAssignedTime}ms for all tasks {string.Join(",", Manager.ActiveTaskIds)}");
                    if (State == ThreadState.PARTITIONS_ASSIGNED)
                        SetState(ThreadState.RUNNING);
                }

                changelogReader.Restore();
            }
        }

        private TimeSpan GetTimeout()
        {
            if (State == ThreadState.PARTITIONS_ASSIGNED || State == ThreadState.PARTITIONS_REVOKED ||
                State == ThreadState.PENDING_SHUTDOWN)
                return TimeSpan.Zero;
            if (State == ThreadState.RUNNING || State == ThreadState.STARTING)
                return consumeTimeout;

            log.LogError("{LogPrefix}Unexpected state {State} during normal iteration", logPrefix, State);
            throw new StreamsException($"Unexpected state {State} during normal iteration");
        }

        private int AddToTasks(IEnumerable<ConsumeResult<byte[], byte[]>> records)
        {
            int count = 0;
            foreach (var record in records)
            {
                count++;
                var task = Manager.ActiveTaskFor(record.TopicPartition);
                if (task != null)
                {
                    if (task.IsClosed)
                    {
                        var message =
                            $"Stream task {task.Id} is already closed, probably because it got unexpectedly migrated to another thread already. Notifying the thread to trigger a new rebalance immediately";
                        log.LogInformation(message);
                        throw new TaskMigratedException(message);
                    }

                    task.AddRecord(record);
                }
            }

            return count;
        }

        private ExceptionHandlerResponse TreatException(Exception exception)
        {
            if (exception is DeserializationException || exception is ProductionException)
            {
                return ExceptionHandlerResponse.FAIL;
            }

            var response = streamConfig.InnerExceptionHandler(exception);
            return response;
        }

        public void Start(CancellationToken token)
        {
            log.LogInformation("{LogPrefix}Starting", logPrefix);
            if (SetState(ThreadState.STARTING) == null)
            {
                log.LogInformation("{LogPrefix}StreamThread already shutdown. Not running", logPrefix);
                IsRunning = false;
                return;
            }

            this.token = token;
            IsRunning = true;
            consumer.Subscribe(builder.GetSourceTopics());
            thread.Start();

            ThreadMetrics.CreateStartThreadSensor(threadId, DateTime.UtcNow.GetMilliseconds(), streamMetricsRegistry);
        }

        public IEnumerable<ITask> ActiveTasks => Manager.ActiveTasks;

        public long LastPartitionAssignedTime { get; internal set; }

        #endregion

        private void ManageExceptionDuringAssignment(Exception e, IEnumerable<TopicPartition> partitions)
        {
            log.LogError(e,
                $"{logPrefix}Encountered the following unexpected Kafka exception during assignment partitions ({string.Join(",", partitions)}), this usually indicate Streams internal errors");
            exception = e;
        }

        private void HandleTaskMigrated(TaskMigratedException e)
        {
            log.LogWarning(e,
                "{LogPrefix}Detected that the thread is being fenced. This implies that this thread missed a rebalance and dropped out of the consumer group. Will close out all assigned tasks and rejoin the consumer group",
                logPrefix);

            Manager.HandleLostAll();
            consumer.Unsubscribe();
            consumer.Subscribe(builder.GetSourceTopics());
        }

        private void HandleInnerException()
        {
            log.LogWarning(
                "{LogPrefix}Detected that the thread throw an inner exception. Your configuration manager has decided to continue running stream processing. So will close out all assigned tasks and rejoin the consumer group",
                logPrefix);

            Manager.HandleLostAll();
            consumer.Unsubscribe();
            consumer.Subscribe(builder.GetSourceTopics());
        }

        internal int Commit() // for testing
        {
            int committed = 0;
            if (MonotonicClock.ElapsedSince(lastCommit) > commitTimeMs)
            {
                long beginCommit = MonotonicClock.CurrentMs;
                log.LogDebug(
                    "Committing all active tasks {TaskIDs} since {DateTime}ms has elapsed (commit interval is {CommitTime}ms)",
                    string.Join(",", Manager.ActiveTaskIds), MonotonicClock.ElapsedSince(lastCommit),
                    commitTimeMs);
                committed = Manager.CommitAll();
                if (committed > 0)
                    log.LogDebug("Committed all active tasks {TaskIDs} in {TimeElapsed}ms",
                        string.Join(",", Manager.ActiveTaskIds), MonotonicClock.ElapsedSince(beginCommit));

                if (committed == -1)
                {
                    log.LogDebug(
                        "Unable to commit as we are in the middle of a rebalance, will try again when it completes");
                }
                else
                {
                    Interlocked.Exchange(ref lastCommit, MonotonicClock.CurrentMs);
                }
            }

            return committed;
        }

        private void CloseThread()
        {
            try
            {
                if (thread.ThreadState != System.Threading.ThreadState.Unstarted)
                {
                    thread.Join();
                }
            }
            catch (Exception e)
            {
                log.LogError(e,
                    "{LogPrefix}Failed to close stream thread due to the following error:", logPrefix);
            }
        }

        private void CompleteShutdown(bool failed = false)
        {
            try
            {
                if (!IsDisposable)
                {
                    log.LogInformation("{LogPrefix}Shutting down", logPrefix);

                    // Flag the failure before transitioning to PENDING_SHUTDOWN, so the failure is
                    // propagated to the client before any potentially blocking close operation (see #480)
                    IsFailed = failed;
                    if (failed) changelogReader.FailRestorations();
                    SetState(ThreadState.PENDING_SHUTDOWN);

                    IsRunning = false;

                    RunShutdownStep("closing the task manager", () => Manager.Close());
                    RunShutdownStep("closing the consumer", () =>
                    {
                        consumer.Unsubscribe();
                        consumer.Close();
                    });
                    RunShutdownStep("disposing the consumer", () => consumer.Dispose());

                    streamMetricsRegistry.RemoveThreadSensors(threadId);
                    log.LogInformation($"{logPrefix}Shutdown complete");
                    IsDisposable = true;
                }
            }
            catch (Exception e)
            {
                log.LogError(e,
                    "{LogPrefix}Failed to close stream thread due to the following error:", logPrefix);
            }
            finally
            {
                CancelPendingRestorations();
                SetState(ThreadState.DEAD);
            }
        }

        // The changelog reader is normally cleared by the close of the task manager. If that close throws or is abandoned,
        // the unfinished restorations of the thread are cancelled here, so they are not reported as pending forever.
        // Idempotent: entries already failed or cancelled are kept.
        private void CancelPendingRestorations()
        {
            try
            {
                changelogReader.CancelRestorations();
            }
            catch (Exception e)
            {
                log.LogError(e, "{LogPrefix}Failed to cancel the pending restorations", logPrefix);
            }
        }

        /// <summary>
        /// Run a blocking shutdown step, bounded by <see cref="IStreamConfig.StreamThreadShutdownTimeout"/>.
        /// If the step doesn't complete in time, it is abandoned (it keeps running in a background thread) and the shutdown goes on,
        /// so the thread is guaranteed to reach the DEAD state.
        /// Exceptions thrown by the step are rethrown.
        /// </summary>
        private void RunShutdownStep(string stepName, Action step)
        {
            TimeSpan timeout = streamConfig?.StreamThreadShutdownTimeout ?? Timeout.InfiniteTimeSpan;
            if (timeout <= TimeSpan.Zero)
            {
                step();
                return;
            }

            Exception stepException = null;
            // the step runs in a dedicated thread named like the stream thread,
            // because some components (metrics, ...) rely on the current thread name
            var stepThread = new Thread(() =>
            {
                try
                {
                    step();
                }
                catch (Exception e)
                {
                    stepException = e;
                }
            })
            {
                Name = thread.Name,
                IsBackground = true
            };
            stepThread.Start();

            if (!stepThread.Join(timeout))
            {
                log.LogError(
                    "{LogPrefix}Timeout ({Timeout}ms) expired while {ShutdownStep}, this step is abandoned and the shutdown continues",
                    logPrefix, timeout.TotalMilliseconds, stepName);
                return;
            }

            if (stepException != null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(stepException).Throw();
        }

        private IEnumerable<ConsumeResult<byte[], byte[]>> PollRequest(TimeSpan ts)
        {
            if (!restorationInProgress && !Manager.RebalanceInProgress)
            {
                lastPollMs = MonotonicClock.CurrentMs;
                Interlocked.Exchange(ref lastPollStatusMs, MonotonicClock.CurrentMs);
                return consumer.ConsumeRecords(ts, streamConfig.MaxPollRecords);
            }

            Thread.Sleep(ts);
            return new List<ConsumeResult<byte[], byte[]>>();
        }

        internal ThreadState SetState(ThreadState newState)
        {
            ThreadState oldState;

            lock (stateLock)
            {
                oldState = State;

                if (State == ThreadState.PENDING_SHUTDOWN && newState != ThreadState.DEAD)
                {
                    log.LogDebug(
                        "{LogPrefix}Ignoring request to transit from PENDING_SHUTDOWN to {NewState}: only DEAD state is a valid next state",
                        logPrefix, newState);
                    // when the state is already in PENDING_SHUTDOWN, all other transitions will be
                    // refused but we do not throw exception here
                    return null;
                }
                else if (State == ThreadState.DEAD)
                {
                    log.LogDebug(
                        "{LogPrefix}Ignoring request to transit from DEAD to {NewState}: no valid next state after DEAD",
                        logPrefix,
                        newState);
                    // when the state is already in NOT_RUNNING, all its transitions
                    // will be refused but we do not throw exception here
                    return null;
                }
                else if (!State.IsValidTransition(newState))
                {
                    string logPrefix = "";
                    log.LogError("{LogPrefix}Unexpected state transition from {OldState} to {NewState}", logPrefix,
                        oldState,
                        newState);
                    throw new StreamsException($"{logPrefix}Unexpected state transition from {oldState} to {newState}");
                }
                else
                {
                    log.LogInformation("{LogPrefix}State transition from {OldState} to {NewState}", logPrefix, oldState,
                        newState);
                }

                State = newState;
                lastStateChangeMs = MonotonicClock.CurrentMs;
            }

            StateChanged?.Invoke(this, oldState, State);

            return oldState;
        }

        /// <summary>
        /// Snapshot of the thread: the state and its timestamp are read together under the state lock, which <see cref="SetState"/>
        /// releases before it raises <see cref="StateChanged"/> (so no handler can block it), the other clocks are read atomically.
        /// </summary>
        /// <param name="nowMs">Current value of the monotonic clock, see <see cref="MonotonicClock.CurrentMs"/>.</param>
        internal StreamThreadStatus GetStatus(long nowMs)
        {
            ThreadState state;
            long stateChangedMs;

            lock (stateLock)
            {
                state = State;
                stateChangedMs = lastStateChangeMs;
            }

            long polledMs = Interlocked.Read(ref lastPollStatusMs);
            long committedMs = Interlocked.Read(ref lastCommit);

            return new StreamThreadStatus(
                Name,
                StatusMapping.ToPublic(state),
                StatusMapping.Elapsed(nowMs, stateChangedMs),
                polledMs < 0 ? null : StatusMapping.Elapsed(nowMs, polledMs),
                StatusMapping.Elapsed(nowMs, committedMs));
        }

        // FOR TEST
        internal IEnumerable<TopicPartitionOffset> GetCommittedOffsets(IEnumerable<TopicPartition> partitions,
            TimeSpan timeout)
            => consumer.Committed(partitions, timeout);
    }
}