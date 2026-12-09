using System.Collections.Generic;
using Confluent.Kafka;

namespace Streamiz.Kafka.Net.Processors.Internal
{
    internal interface IChangelogReader : IChangelogRegister
    {
        void Restore();
        void Clear();
        void FailRestorations();
        void CancelRestorations();
        bool IsEmpty { get; }
        IEnumerable<TopicPartition> CompletedChangelogs { get; }
    }
}
