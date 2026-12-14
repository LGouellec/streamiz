using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using Confluent.Kafka;
using Moq;
using NUnit.Framework;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.Errors;
using Streamiz.Kafka.Net.Metrics;
using Streamiz.Kafka.Net.Mock.Sync;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.Processors.Internal;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.State;
using static Streamiz.Kafka.Net.Processors.Internal.StoreChangelogReader;

namespace Streamiz.Kafka.Net.Tests.Private
{
    public class StoreChangelogReaderTests
    {
        private string stateDir;
        private string changelogTopic;
        private IStreamConfig config;
        private SyncKafkaSupplier supplier;
        private RocksDbKeyValueStore store;
        private StoreChangelogReader storeChangelogReader;
        private ProcessorStateManager stateMgr;
        private ProcessorContext context;
        private IConsumer<byte[], byte[]> restoreConsumer;
        private StatestoreRestoreManager restoreManager;

        private Message<byte[], byte[]> CreateMessage(string topic, string key, string value)
        {
            StringSerDes stringSerDes = new StringSerDes();
            return new Message<byte[], byte[]>
            {
                Key = stringSerDes.Serialize(key, new SerializationContext(MessageComponentType.Key, topic)),
                Value = stringSerDes.Serialize(value, new SerializationContext(MessageComponentType.Key, topic))
            };
        }

        [SetUp]
        public void Init()
        {
            stateDir = Path.Combine(".", Guid.NewGuid().ToString());
            config = new StreamConfig<StringSerDes, StringSerDes>();
            config.ApplicationId = "test-storechangelog-app";
            config.StateDir = stateDir;
            config.PollMs = 100;

            supplier = new SyncKafkaSupplier();
            var producer = supplier.GetProducer(config.ToProducerConfig());
            restoreConsumer = supplier.GetRestoreConsumer(config.ToConsumerConfig());

            var topicPart = new TopicPartition("topic", 0);
            changelogTopic = "store-changelog-topic";
            var changelogsTopics = new Dictionary<string, string>();
            changelogsTopics.Add("store", changelogTopic);
            var id = new TaskId
            {
                Id = 0,
                Partition = 0
            };

            store = new RocksDbKeyValueStore("store", "rocksdb");
            restoreManager = new StatestoreRestoreManager(null);
            storeChangelogReader =
                new StoreChangelogReader(config, restoreConsumer, "thread-0", restoreManager, new StreamMetricsRegistry());
            stateMgr = new ProcessorStateManager(
                id,
                topicPart.ToSingle(),
                changelogsTopics,
                storeChangelogReader,
                new OffsetCheckpointFile(Path.Combine(config.StateDir, config.ApplicationId, $"{id.Id}-{id.Partition}"))
            );

            Mock<AbstractTask> moq = new Mock<AbstractTask>();
            moq.Setup(t => t.Id).Returns(new TaskId {Id = 0, Partition = 0});

            context = new ProcessorContext(moq.Object, config, stateMgr, new StreamMetricsRegistry());
            store.Init(context, store);

            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key1", "value1"));
            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key2", "value2"));
        }

        [TearDown]
        public void Dispose()
        {
            stateMgr.Close();
            storeChangelogReader.Clear();
            Directory.Delete(config.StateDir, true);
        }

        [Test]
        public void RestoreComplete()
        {
            storeChangelogReader.Restore();

            Assert.AreEqual(2, store.All().ToList().Count);

            var metadata = storeChangelogReader.GetMetadata(new TopicPartition(changelogTopic, 0));
            Assert.IsNotNull(metadata);
            Assert.AreEqual(ChangelogState.COMPLETED, metadata.ChangelogState);
            Assert.AreEqual(2, metadata.RestoreEndOffset);
            Assert.AreEqual(2, metadata.TotalRestored);
        }

        [Test]
        public void RestoreFromRecovery()
        {
            storeChangelogReader.Restore();
            stateMgr.Checkpoint();
            stateMgr.Close();
            store.Init(context, store);
            stateMgr.InitializeOffsetsFromCheckpoint();

            var producer = supplier.GetProducer(config.ToProducerConfig());
            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key3", "value3"));
            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key4", "value4"));

            restoreConsumer.Resume(new TopicPartition(changelogTopic, 0).ToSingle());

            storeChangelogReader.Restore();
            stateMgr.Checkpoint();
            stateMgr.Close();

            File.Delete(Path.Combine(config.StateDir, config.ApplicationId, "0-0", ".checkpoint"));

            store.Init(context, store);
            stateMgr.InitializeOffsetsFromCheckpoint();

            restoreConsumer.Resume(new TopicPartition(changelogTopic, 0).ToSingle());

            storeChangelogReader.Restore();

            Assert.AreEqual(4, store.All().ToList().Count);

            var metadata = storeChangelogReader.GetMetadata(new TopicPartition(changelogTopic, 0));
            Assert.IsNotNull(metadata);
            Assert.AreEqual(ChangelogState.COMPLETED, metadata.ChangelogState);
            Assert.AreEqual(4, metadata.RestoreEndOffset);
            Assert.AreEqual(2, metadata.TotalRestored);
        }

        [Test]
        public void RestoreFromScratch()
        {
            storeChangelogReader.Restore();
            stateMgr.Checkpoint();
            stateMgr.Close();

            var producer = supplier.GetProducer(config.ToProducerConfig());
            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key3", "value3"));
            producer.Produce(changelogTopic, CreateMessage(changelogTopic, "key4", "value4"));

            // delete state dir rocksdb
            Directory.Delete(Path.Combine(config.StateDir), true);

            restoreConsumer.Resume(new TopicPartition(changelogTopic, 0).ToSingle());
            store.Init(context, store);
            stateMgr.InitializeOffsetsFromCheckpoint();

            storeChangelogReader.Restore();

            Assert.AreEqual(4, store.All().ToList().Count);

            var metadata = storeChangelogReader.GetMetadata(new TopicPartition(changelogTopic, 0));
            Assert.IsNotNull(metadata);
            Assert.AreEqual(ChangelogState.COMPLETED, metadata.ChangelogState);
            Assert.AreEqual(4, metadata.RestoreEndOffset);
            Assert.AreEqual(4, metadata.TotalRestored);
        }

        [Test]
        public void RestoreFromInvalidOffset()
        {
            storeChangelogReader.Restore();
            stateMgr.Checkpoint();
            stateMgr.Close();

            // set an invalid offset in checkpoint file
            StringBuilder sb = new StringBuilder();
            sb.AppendLine("0").AppendLine("1").AppendLine("store-changelog-topic 0 -100");
            File.WriteAllText(Path.Combine(config.StateDir, config.ApplicationId, "0-0", ".checkpoint"), sb.ToString());

            restoreConsumer.Resume(new TopicPartition(changelogTopic, 0).ToSingle());
            store.Init(context, store);
            stateMgr.InitializeOffsetsFromCheckpoint();

            storeChangelogReader.Restore();

            Assert.AreEqual(2, store.All().ToList().Count);

            var metadata = storeChangelogReader.GetMetadata(new TopicPartition(changelogTopic, 0));
            Assert.IsNotNull(metadata);
            Assert.AreEqual(ChangelogState.COMPLETED, metadata.ChangelogState);
            Assert.AreEqual(2, metadata.RestoreEndOffset);
            Assert.AreEqual(2, metadata.TotalRestored);
        }

        [Test]
        public void RegisterFailed()
        {
            Assert.Throws<StreamsException>(
                () => storeChangelogReader.Register(new TopicPartition("test", 0), stateMgr));
        }

        [Test]
        public void TestHasRestoredEnd()
        {
            ChangelogMetadata metadata = new ChangelogMetadata
            {
                RestoreEndOffset = null
            };
            Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));

            metadata = new ChangelogMetadata
            {
                RestoreEndOffset = 0
            };
            Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));

            metadata = new ChangelogMetadata
            {

                RestoreEndOffset = Offset.Unset
            };
            Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));

            restoreConsumer.Commit(new List<TopicPartitionOffset>()
            {
                new TopicPartitionOffset(new TopicPartition(changelogTopic, 0), 10)
            });
            
            metadata = new ChangelogMetadata
            {
                RestoreEndOffset = 10,
                CurrentOffset = 12,
                BufferedRecords = new List<ConsumeResult<byte[], byte[]>>(),
                StoreMetadata = new ProcessorStateManager.StateStoreMetadata()
                {
                    ChangelogTopicPartition = new TopicPartition(changelogTopic, 0)
                }
            };
            Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));
        }
        
        [Test]
        public void TestBeginOffsetBiggerEndOffset()
        {
            ChangelogMetadata metadata = new ChangelogMetadata
            {
                RestoreEndOffset = 14,
                BeginOffset = 15,
                BufferedRecords = new List<ConsumeResult<byte[], byte[]>>(),
                StoreMetadata = stateMgr.GetStoreMetadata(new TopicPartition(changelogTopic, 0))
            };
            
          Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));
        }

        [Test]
        public void HasRestoredToEnd_WhenBufferedPastEndOffset_ReturnsTrue()
        {
            // Records written after the end-offset snapshot must not block completion (#468).
            var metadata = new ChangelogMetadata
            {
                RestoreEndOffset = 100,
                CurrentOffset = 99,
                BufferedRecords = new List<ConsumeResult<byte[], byte[]>>
                {
                    new ConsumeResult<byte[], byte[]>
                    {
                        Topic = changelogTopic,
                        Partition = 0,
                        Offset = 101,
                        Message = new Message<byte[], byte[]> { Key = new byte[] { 1 }, Value = new byte[] { 2 } }
                    }
                },
                StoreMetadata = new ProcessorStateManager.StateStoreMetadata
                {
                    ChangelogTopicPartition = new TopicPartition(changelogTopic, 0)
                }
            };

            Assert.IsTrue(storeChangelogReader.HasRestoredToEnd(metadata));
        }

        [Test]
        public void HasRestoredToEnd_WhenFirstBufferedRecordBeforeEndOffset_ReturnsFalse()
        {
            // First remaining buffered record hasn't reached the end offset yet, restoration must continue.
            var metadata = new ChangelogMetadata
            {
                RestoreEndOffset = 100,
                BeginOffset = 0,
                CurrentOffset = 50,
                BufferedRecords = new List<ConsumeResult<byte[], byte[]>>
                {
                    new ConsumeResult<byte[], byte[]>
                    {
                        Topic = changelogTopic,
                        Partition = 0,
                        Offset = 99,
                        Message = new Message<byte[], byte[]> { Key = new byte[] { 1 }, Value = new byte[] { 2 } }
                    }
                },
                StoreMetadata = new ProcessorStateManager.StateStoreMetadata
                {
                    ChangelogTopicPartition = new TopicPartition(changelogTopic, 0)
                }
            };

            Assert.IsFalse(storeChangelogReader.HasRestoredToEnd(metadata));
        }

        [Test]
        public void BufferedRecords_WhenRestoreEndOffsetIsNull_IncludesAllRecordsInBufferedLimit()
        {
            var topicPartition = new TopicPartition(changelogTopic, 0);
            var metadata = storeChangelogReader.GetMetadata(topicPartition);
            metadata.ChangelogState = ChangelogState.RESTORING;
            metadata.RestoreEndOffset = null;

            var records = new List<ConsumeResult<byte[], byte[]>>
            {
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 0,
                    Message = new Message<byte[], byte[]> { Key = new byte[] { 1 }, Value = new byte[] { 1 } }
                },
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 1,
                    Message = new Message<byte[], byte[]> { Key = new byte[] { 2 }, Value = new byte[] { 2 } }
                }
            };

            storeChangelogReader.BufferedRecords(records);

            Assert.AreEqual(2, metadata.BufferedRecords.Count);
            Assert.AreEqual(2, metadata.BufferedLimit);
        }

        [Test]
        public void BufferedRecords_WhenRecordOffsetEqualsEndOffset_IsBufferedButExcludedFromLimit()
        {
            // Exclusive end offset (#468 fix): a record landing exactly at the end offset (or past it)
            // is kept in the buffer for the next restoration pass but must not extend BufferedLimit.
            var topicPartition = new TopicPartition(changelogTopic, 0);
            var metadata = storeChangelogReader.GetMetadata(topicPartition);
            metadata.ChangelogState = ChangelogState.RESTORING;
            metadata.RestoreEndOffset = 2;

            var records = new List<ConsumeResult<byte[], byte[]>>
            {
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 0,
                    Message = new Message<byte[], byte[]> { Key = new byte[] { 1 }, Value = new byte[] { 1 } }
                },
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 1,
                    Message = new Message<byte[], byte[]> { Key = new byte[] { 2 }, Value = new byte[] { 2 } }
                },
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 2, // == RestoreEndOffset
                    Message = new Message<byte[], byte[]> { Key = new byte[] { 3 }, Value = new byte[] { 3 } }
                }
            };

            storeChangelogReader.BufferedRecords(records);

            Assert.AreEqual(3, metadata.BufferedRecords.Count);
            Assert.AreEqual(2, metadata.BufferedLimit);
        }

        [Test]
        public void BufferedRecords_WhenKeyIsNull_RecordIsSkipped()
        {
            var topicPartition = new TopicPartition(changelogTopic, 0);
            var metadata = storeChangelogReader.GetMetadata(topicPartition);
            metadata.ChangelogState = ChangelogState.RESTORING;
            metadata.RestoreEndOffset = null;

            var records = new List<ConsumeResult<byte[], byte[]>>
            {
                new ConsumeResult<byte[], byte[]>
                {
                    Topic = changelogTopic, Partition = 0, Offset = 0,
                    Message = new Message<byte[], byte[]> { Key = null, Value = new byte[] { 1 } }
                }
            };

            storeChangelogReader.BufferedRecords(records);

            Assert.AreEqual(0, metadata.BufferedRecords.Count);
            Assert.AreEqual(0, metadata.BufferedLimit);
        }

        private IReadOnlyList<RestorationInfo> Restorations()
            => restoreManager.Tracker.Snapshot(MonotonicClock.CurrentMs);

        [Test]
        public void RegisteredChangelogIsTrackedAsNotStarted()
        {
            var restoration = Restorations().Single();

            Assert.AreEqual("store", restoration.StoreName);
            Assert.AreEqual(new TopicPartition(changelogTopic, 0), restoration.TopicPartition);
            Assert.AreEqual("thread-0", restoration.ThreadName);
            Assert.AreEqual(RestorationStatus.NotStarted, restoration.Status);
        }

        [Test]
        public void CompletedRestorationIsTrackedAsRestored()
        {
            storeChangelogReader.Restore();

            var restoration = Restorations().Single();

            Assert.AreEqual(RestorationStatus.Restored, restoration.Status);
            Assert.AreEqual(2L, restoration.EndOffset);
            Assert.AreEqual(0L, restoration.RemainingRecords);
            Assert.AreEqual(1L, restoration.CurrentOffset);
        }

        [Test]
        public void UnregisteringARestoredChangelogRemovesTheEntry()
        {
            storeChangelogReader.Restore();

            storeChangelogReader.Unregister(new TopicPartition(changelogTopic, 0).ToSingle());

            Assert.IsEmpty(Restorations());
        }

        [Test]
        public void UnregisteringAPendingChangelogMarksItCancelled()
        {
            storeChangelogReader.Unregister(new TopicPartition(changelogTopic, 0).ToSingle());

            Assert.AreEqual(RestorationStatus.Cancelled, Restorations().Single().Status);
        }

        [Test]
        public void FailRestorationsMarksPendingEntriesFailed()
        {
            storeChangelogReader.FailRestorations();

            Assert.AreEqual(RestorationStatus.Failed, Restorations().Single().Status);
        }

        [Test]
        public void ClearMarksPendingEntriesCancelled()
        {
            storeChangelogReader.Clear();

            var restoration = Restorations().Single();
            Assert.AreEqual(RestorationStatus.Cancelled, restoration.Status);
            Assert.AreEqual("thread-0", restoration.ThreadName);
        }

        [Test]
        public void ClearRemovesRestoredEntries()
        {
            storeChangelogReader.Restore();

            storeChangelogReader.Clear();

            Assert.IsEmpty(Restorations());
        }

        private StoreChangelogReader ReaderWithWatermarks(long low, long high)
        {
            var consumer = new Mock<IConsumer<byte[], byte[]>>();
            consumer.Setup(c => c.QueryWatermarkOffsets(It.IsAny<TopicPartition>(), It.IsAny<TimeSpan>()))
                .Returns(new WatermarkOffsets(low, high));
            consumer.Setup(c => c.Assignment).Returns(new List<TopicPartition>());

            var reader = new StoreChangelogReader(config, consumer.Object, "thread-0", restoreManager, new StreamMetricsRegistry());
            reader.Register(new TopicPartition(changelogTopic, 0), stateMgr);
            return reader;
        }

        [Test]
        public void CheckpointBelowLowWatermarkCountsTheFirstRecordAsRemaining()
        {
            // records 5..9 are in the changelog, the checkpoint (2) is no longer there: 5 records to restore
            stateMgr.GetStoreMetadata(new TopicPartition(changelogTopic, 0)).Offset = 2;
            var reader = ReaderWithWatermarks(5, 10);

            reader.Restore();

            var restoration = Restorations().Single(r => r.Status == RestorationStatus.Restoring);
            Assert.AreEqual(10L, restoration.EndOffset);
            Assert.AreEqual(4L, restoration.CurrentOffset);
            Assert.AreEqual(5L, restoration.RemainingRecords);
        }

        [TestCase(6L, 3L)]
        [TestCase(8L, 1L)]
        public void CheckpointFileOffsetIsTheNextRecordToRestore(long lastRestored, long expectedRemaining)
        {
            // the checkpoint file stores lastRestored + 1, the next record to read; records 5..9 are in the changelog
            var storeMetadata = stateMgr.GetStoreMetadata(new TopicPartition(changelogTopic, 0));
            storeMetadata.Offset = lastRestored;
            stateMgr.Checkpoint();
            storeMetadata.Offset = null;
            stateMgr.InitializeOffsetsFromCheckpoint();
            var reader = ReaderWithWatermarks(5, 10);

            reader.Restore();

            var restoration = Restorations().Single(r => r.Status == RestorationStatus.Restoring);
            Assert.AreEqual(lastRestored, restoration.CurrentOffset);
            Assert.AreEqual(expectedRemaining, restoration.RemainingRecords);
        }

        [Test]
        public void RecycledStoreOffsetIsTheLastRestoredRecord()
        {
            // recycled store: its offset (6) is the last restored record; records 5..9 are in the changelog, 3 records to restore
            stateMgr.GetStoreMetadata(new TopicPartition(changelogTopic, 0)).Offset = 6;
            var reader = ReaderWithWatermarks(5, 10);

            reader.Restore();

            var restoration = Restorations().Single(r => r.Status == RestorationStatus.Restoring);
            Assert.AreEqual(6L, restoration.CurrentOffset);
            Assert.AreEqual(3L, restoration.RemainingRecords);
        }

        [Test]
        public void FailRestorationsKeepsRestoredEntries()
        {
            storeChangelogReader.Restore();

            storeChangelogReader.FailRestorations();

            Assert.AreEqual(RestorationStatus.Restored, Restorations().Single().Status);
        }
    }
}