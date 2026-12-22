import {useState} from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import Layout from '@theme/Layout';
import Heading from '@theme/Heading';
import CodeBlock from '@theme/CodeBlock';
import styles from './index.module.css';

// The same logical message on two native bindings. The envelope and payload never change;
// only the native shell and the CloudEvents header prefix do. Prefixes follow the CloudEvents
// Kafka and AMQP binary bindings documented in docs/transports/envelopes.
const shells = [
  {
    id: 'kafka',
    label: 'Kafka',
    client: 'Dekaf producer record',
    native: [
      ['topic', 'orders.placed'],
      ['key', 'c-42'],
    ],
    prefix: 'ce_',
  },
  {
    id: 'servicebus',
    label: 'Azure Service Bus',
    client: 'ServiceBusMessage',
    native: [
      ['queue', 'orders.placed'],
      ['SessionId', 'c-42'],
    ],
    prefix: 'cloudEvents:',
  },
];

const envelope = [
  ['id', '0193c0de-5b1a-7c2e-9f41-6a0d2b7e1c55'],
  ['type', 'orders.placed;v=1'],
  ['source', '/orders'],
  ['time', '2026-11-01T09:30:00.0000000Z'],
  ['specversion', '1.0'],
];

const payload = '{ "orderId": "A-1001", "customerId": "c-42" }';

function Layers() {
  const [active, setActive] = useState(shells[0].id);
  const shell = shells.find((item) => item.id === active);

  const onKeyDown = (event) => {
    const index = shells.findIndex((item) => item.id === active);
    const next = {ArrowRight: index + 1, ArrowLeft: index - 1 + shells.length, Home: 0, End: shells.length - 1}[event.key];
    if (next === undefined) {
      return;
    }
    event.preventDefault();
    const target = shells[next % shells.length];
    setActive(target.id);
    document.getElementById(`shell-tab-${target.id}`)?.focus();
  };

  return (
    <figure className={styles.figure}>
      <div className={styles.tabs} role="tablist" aria-label="Native transport">
        {shells.map((item) => (
          <button
            key={item.id}
            type="button"
            role="tab"
            id={`shell-tab-${item.id}`}
            aria-selected={item.id === active}
            aria-controls="shell-panel"
            tabIndex={item.id === active ? 0 : -1}
            className={clsx(styles.tab, item.id === active && styles.tabActive)}
            onClick={() => setActive(item.id)}
            onKeyDown={onKeyDown}>
            {item.label}
          </button>
        ))}
      </div>
      <div id="shell-panel" role="tabpanel" aria-labelledby={`shell-tab-${shell.id}`} className={styles.native}>
        <p className={styles.layerName}>
          <strong>{shell.client}</strong>
          <span>sent and settled by the native client</span>
        </p>
        <dl className={styles.fields}>
          {shell.native.map(([name, value]) => (
            <div key={name}>
              <dt>{name}</dt>
              <dd>{value}</dd>
            </div>
          ))}
        </dl>
        <div className={styles.relayer}>
          <p className={styles.layerName}>
            <strong>CloudEvents envelope</strong>
            <span>written by Relayer as native headers</span>
          </p>
          <dl className={styles.fields}>
            {envelope.map(([name, value]) => (
              <div key={name}>
                <dt>
                  <span className={styles.prefix}>{shell.prefix}</span>
                  {name}
                </dt>
                <dd>{value}</dd>
              </div>
            ))}
            <div>
              <dt>traceparent</dt>
              <dd>00-4bf92f35…-00f067aa…-01</dd>
            </div>
          </dl>
          <div className={styles.payload}>
            <p className={styles.layerName}>
              <strong>OrderPlaced</strong>
              <span>your record, serialized with source-generated JSON</span>
            </p>
            <code>{payload}</code>
          </div>
        </div>
      </div>
      <figcaption>
        Switch the transport: the envelope and your message stay the same. Only the native client changes.
      </figcaption>
    </figure>
  );
}

function Hero() {
  return (
    <header className={styles.hero}>
      <div className={clsx('container', styles.heroGrid)}>
        <div className={styles.heroCopy}>
          <Heading as="h1" className={styles.wordmark}>
            Relayer
          </Heading>
          <p className={styles.lede}>
            Add retries and tracing to one .NET consumer. Keep your producer, broker, HTTP endpoints, mediator and
            database. The native client still handles I/O, ordering and settlement.
          </p>
          <div className={styles.actions}>
            <Link className={styles.primary} to="/docs/intro#what-makes-relayer-different">
              See what makes it different
            </Link>
            <Link className={styles.secondary} to="https://github.com/thomhurst/Relayer">
              View on GitHub
            </Link>
          </div>
          <p className={styles.heroStatus}>
            Pre-1.0. Sagas and PostgreSQL durable local transport are preview.{' '}
            <Link to="/docs/contributing/releases#proposed-10-compatibility-checklist">Compatibility plans</Link>
          </p>
        </div>
        <Layers />
      </div>
    </header>
  );
}

const split = {
  relayer: [
    ['Serialization', 'System.Text.Json source generation by default; optional Protobuf and MessagePack with explicit generated contracts and Native AOT coverage, and startup-prepared Avro/schema registry.'],
    ['Message identity', 'Stable names like orders.placed;v=1 on the wire, never CLR type names.'],
    ['Message versioning', 'Explicit upcaster chains upgrade older contracts before single-message and batch handlers.'],
    ['Failure handling', 'Classification, immediate retries, delayed redelivery, dead-letter copies with full history.'],
    ['Outbox and inbox', 'Opt in to commit outgoing messages or incoming receipts with database changes.'],
    ['Telemetry', 'OpenTelemetry messaging conventions, with one ActivitySource and one Meter.'],
    ['Startup validation', 'Routes, handlers, scheduling, transaction requirements and endpoint capabilities are checked before consumers start.'],
  ],
  native: [
    ['Sending and receiving', 'Dekaf, the Azure SDK, the AWS SDK and RabbitMQ.Client do the I/O.'],
    ['Settlement', 'Complete, abandon, ack, commit. Relayer only decides which one.'],
    ['Ordering', 'Partition keys, sessions and FIFO message groups, used as they are.'],
    ['Dead-letter queues', 'Native dead-lettering when it can preserve error metadata on demand.'],
    ['Configuration', 'ProducerBuilder, ServiceBusClientOptions, ConnectionFactory, passed through unchanged.'],
    ['The raw message', 'Always one call away from a handler, through the feature collection.'],
  ],
};

function Split() {
  return (
    <section className={styles.section}>
      <div className="container">
        <Heading as="h2" className={styles.sectionTitle}>
          Who does what
        </Heading>
        <p className={styles.sectionLede}>
          Relayer is not another broker abstraction. It owns the work that is the same on every broker and leaves the
          rest to the client you already trust.
        </p>
        <div className={styles.split}>
          <div className={clsx(styles.column, styles.columnRelayer)}>
            <Heading as="h3">Relayer</Heading>
            <dl>
              {split.relayer.map(([term, text]) => (
                <div key={term}>
                  <dt>{term}</dt>
                  <dd>{text}</dd>
                </div>
              ))}
            </dl>
          </div>
          <div className={clsx(styles.column, styles.columnNative)}>
            <Heading as="h3">The native client</Heading>
            <dl>
              {split.native.map(([term, text]) => (
                <div key={term}>
                  <dt>{term}</dt>
                  <dd>{text}</dd>
                </div>
              ))}
            </dl>
          </div>
        </div>
      </div>
    </section>
  );
}

const callSite = `// Inside kafka.Options.Configure
options.ConfigureConsumer = native =>
    native.WithAutoOffsetReset(AutoOffsetReset.Earliest);

// Inside relayer.Kafka
kafka.Consume("orders", consumer =>
{
    consumer.Options.Group = "orders-audit";
    consumer.Failures(new FailureOptions
    {
        RetryDelays = [TimeSpan.FromMilliseconds(100)],
        DeadLetterEndpoint = "orders.dead-letter"
    });
    consumer.Handler<AuditOrder>();
});

// Inside AuditOrder.HandleAsync
var record = context.Kafka().ConsumeResult;
Console.WriteLine($"{message.OrderId} at {record.Partition}/{record.Offset}");`;

function CallSite() {
  return (
    <section className={clsx(styles.section, styles.sectionAlt)}>
      <div className={clsx('container', styles.callSite)}>
        <div>
          <Heading as="h2" className={styles.sectionTitle}>
            Try a read-only Kafka consumer
          </Heading>
          <p className={styles.sectionLede}>
            A native Dekaf producer sends orders with CloudEvents headers. Add an audit group alongside billing.
            Each group tracks its own offsets.
          </p>
          <ul className={styles.points}>
            <li>Configure Dekaf directly and inspect the original record in your handler.</li>
            <li>Retry once, then send a dead-letter copy. <Link to="/docs/guides/reliability">See when to add an outbox</Link>.</li>
            <li>For plain JSON, see <Link to="/docs/transports/envelopes#existing-json-producers">headerless messages</Link>.</li>
          </ul>
          <Link to="/docs/intro#try-one-kafka-consumer">Run both programs</Link>
        </div>
        <CodeBlock language="csharp" title="Relayer.Kafka 0.6.0 excerpts">
          {callSite}
        </CodeBlock>
      </div>
    </section>
  );
}

const status = [
  ['Saga process declarations and Mermaid export', 'Preview: Implemented diagram tooling', true],
  ['Durable saga timeouts through transactional scheduled sends', 'Preview: Implemented', true],
  ['NuGet packaging, symbols and tag release workflow', 'Implemented; pre-1.0 packages on NuGet', true],
  ['Configuration, routes and startup validation', 'Implemented', true],
  ['Source-generated handlers, messages and JSON', 'Implemented', true],
  ['Native AOT handler round trips and trace propagation in CI', 'Implemented', true],
  ['Batch dispatch and receive executor composition', 'Implemented core seam', true],
  ['Send pipeline and middleware', 'Implemented', true],
  ['Fluent consume middleware, inbox and saga registration', 'Implemented; saga registration is preview', true],
  ['Consume pipeline and receive SPI', 'Implemented', true],
  ['Message upcaster chains for single and batch handlers', 'Implemented', true],
  ['Failure classification, retries and dead-letter copies', 'Implemented', true],
  ['Service Bus, Amazon SQS, RabbitMQ, Google Pub/Sub and NATS JetStream consumer failure circuits', 'Implemented', true],
  ['Service Bus dead-letter management and optional authorized HTTP endpoints', 'Implemented', true],
  ['Service Bus, Kafka, RabbitMQ, Amazon SQS, Google Pub/Sub and NATS JetStream dead-letter inspection, filtered redrive and purge', 'Implemented', true],
  ['Manual settlement requests with exception precedence', 'Implemented', true],
  ['Request/response with bounded state and mandatory timeouts', 'Implemented', true],
  ['Declared topology, JSON and SQS/SNS Terraform export', 'Implemented', true],
  ['Service Bus Bicep and Terraform infrastructure export', 'Implemented API and CLI', true],
  ['In-memory transport for tests and samples', 'Implemented', true],
  ['Runnable samples and migration guides', 'Implemented', true],
    ['Service Bus receive binding and manual settlement', 'Implemented', true],
    ['Service Bus sending, client ownership and topology', 'Implemented', true],
    ['Service Bus processors, sessions, telemetry and health', 'Implemented', true],
  ['Packaged transport conformance suite', 'Implemented', true],
  ['Test harness and standalone handler context', 'Implemented', true],
  ['CI performance regression gate, in-memory and native-client benchmarks', <>Implemented, including Kafka and RabbitMQ broker-backed receive comparisons; remaining coverage planned. <Link to="/docs/transports/kafka#performance-validation">Kafka comparison scope</Link></>, true],
  ['Kafka producers, key-ordered parallel consumers, topic existence validation, typed tombstones, dead-letter copies, circuit breaking and offset/timestamp replay', 'Implemented', true],
  ['Named transport serializers and independent Kafka JSON schema registries', 'Implemented; explicit startup contracts', true],
  ['Optional Protobuf and MessagePack serializers', 'Implemented; explicit generated contracts and Native AOT coverage', true],
  ['Avro with generated codecs and startup-prepared schema registry', 'Implemented; explicit generated contracts, Native AOT and trimming supported', true],
  ['SQS receiving, health and SNS topic/queue/subscription topology', 'Implemented', true],
  ['RabbitMQ topology, confirmed sends, receive/settlement and health', 'Implemented', true],
  ['RabbitMQ Streams native connection and topology', <>Unpublished. Sending and receiving are <Link to="https://github.com/thomhurst/Relayer/issues/316">planned</Link> and wait for a client release that fixes <Link to="https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/issues/514">client issue 514</Link></>, true],
  ['Google Cloud Pub/Sub native publishing, streaming pull, durable poison copies and topology', 'Implemented; prepared-client Native AOT coverage', true],
  ['NATS JetStream', 'Implemented; native comparison validated', true],
  ['Apache Pulsar transport', 'Planned; Native AOT prerequisite', false],
  ['AsyncAPI topology and JSON contract export', 'Implemented; protocol bindings unsupported', true],
  ['Kafka parallel receive via Dekaf', 'Implemented; key ordering and native commits', true],
  ['In-memory batch handlers for tests', 'Implemented; queue and partitioned log modes', true],
  ['Kafka batch handlers via Dekaf', 'Implemented; per-message retries and dead-letter copies', true],
  ['Amazon SQS batch handlers', 'Implemented; standard queues, up to 10 messages', true],
  ['NATS JetStream batch handlers', 'Implemented; native fetches with an optional maximum wait', true],
  ['RabbitMQ queue batch handlers', 'Implemented; per-message retries, dead-letter copies and acknowledgements', true],
  ['Google Pub/Sub batch handlers', 'Implemented; per-message retries, dead-letter copies and acknowledgements', true],
  ['Azure Service Bus batch handlers', 'Implemented; queues and subscriptions without sessions', true],
  ['Kafka topic topology via native admin APIs', 'Implemented; validation and create-only provisioning', true],
  ['Kafka to database through the EF Core inbox/outbox', 'Implemented; crash-tested replay', true],
  ['Kafka-to-Kafka exactly-once via native transactions', 'Implemented; handler sends and dead-letter copies commit with offsets', true],
  ['Health checks with application-provided adapters', 'Implemented', true],
  ['Aspire resource connections, health and telemetry', 'Implemented for Kafka and Service Bus', true],
  ['Scoped tenant header propagation', 'Implemented with durable binding and preview PostgreSQL catalog dispatch', true],
  ['Durable outbox contracts and keyed health adapter', 'Implemented core seam', true],
  ['Schema scripts and CLI for PostgreSQL, SQL Server and MySQL, with EF migration paths', 'Implemented schema tooling', true],
  ['PostgreSQL durable reads and fenced claims', 'Implemented store operations', true],
  ['SQL Server outbox transactions and durable stores', 'ADO.NET/Dapper enlistment, atomic consumer inbox for single messages and batches, fenced claims and unordered commit dispatch implemented; leased recovery, poison isolation, retention and dead-row redrive implemented; ordered lane workers implemented; EF Core outbox and inbox implemented', true],
  ['MySQL store, transactions and recovery', 'Implemented ADO.NET/Dapper, atomic inbox for single messages and batches, unordered/ordered sends, poison handling, retention and dead-row redrive; EF Core outbox and inbox implemented', true],

  ['EF Core transaction enlistment for PostgreSQL, SQL Server and MySQL', 'Implemented enqueue path', true],
  ['PostgreSQL ADO.NET and Dapper transactions', 'Implemented enqueue path and atomic consumer inbox, for single messages and batches', true],
  ['Unordered PostgreSQL direct dispatch after EF commit', 'Implemented direct path', true],
  ['EF Core consumer inbox for PostgreSQL, SQL Server and MySQL', 'Implemented deduplication, isolation levels, batch handlers and bounded conflict replay for single messages', true],
  ['Saga state transitions on the EF Core inbox/outbox', 'Preview: Implemented', true],
  ['Kafka connectivity and receiver liveness health adapters', 'Implemented', true],
  ['Service Bus, SQS, RabbitMQ, NATS JetStream and Google Pub/Sub connectivity and receiver liveness health adapters', 'Implemented', true],
  ['Ordered PostgreSQL dispatch and lane leases', 'Implemented with consumer insert sequences', true],
  ['PostgreSQL poison-row limits, key parking and dead-letter management', 'Implemented', true],
  ['PostgreSQL outbox recovery and retention cleanup', 'Implemented', true],
  ['Message lookup API and CLI for PostgreSQL, SQL Server and MySQL', 'Implemented, with opt-in bounded sent history', true],
  ['PostgreSQL CDC outbox dispatch', 'Preview: Implemented; SQL Server CDC planned', true],
  ['Native scoped tenant store selection', 'Implemented with authorized durable binding and preview PostgreSQL catalog dispatch', true],
  ['Send and delivery tracing, settlement, metrics and logs', 'Implemented', true],
  ['PostgreSQL durable local work transport', 'Preview: Implemented with native transactional completion and shared dispatch', true],
  ['PostgreSQL outbox tracing and metrics', 'Implemented', true],
  ['SQS and RabbitMQ delivery tracing, metrics and settlement telemetry', <>Implemented; process and native settlement instrumentation, no Relayer receive spans. <Link to="/docs/guides/telemetry">Telemetry scope</Link></>, true],
];

function Status() {
  return (
    <section className={styles.section}>
      <div className="container">
        <Heading as="h2" className={styles.sectionTitle}>
          Where it stands
        </Heading>
        <p className={styles.sectionLede}>
          Relayer is built in the open. This is what works on <code>main</code> today.
        </p>
        <table className={styles.statusTable}>
          <tbody>
            {status.map(([area, state, done]) => (
              <tr key={area}>
                <th scope="row">{area}</th>
                <td className={done ? styles.done : styles.pending}>{state}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <p>
          Our target is at most 5% throughput overhead versus the native client for receive and direct send
          with default JSON and no outbox. See the <Link to="/docs/transports/kafka#performance-validation">Kafka measurements and limitations</Link>.
        </p>
        <Link to="/docs/roadmap">See the full roadmap</Link>
      </div>
    </section>
  );
}

export default function Home() {
  return (
    <Layout
      title="Messaging for .NET that wraps your broker’s client"
      description="Relayer wraps the native client for Kafka, Azure Service Bus, Amazon SQS/SNS and RabbitMQ, and adds resiliency, outbox/inbox, telemetry, serialization, topology and testing.">
      <Hero />
      <main>
        <Split />
        <CallSite />
        <Status />
      </main>
    </Layout>
  );
}
