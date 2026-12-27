// Transactions, driven through Kafka's own Java client. Run by conformance.py:
//
//     java -cp 'build/kafka_2.13-4.4.0/libs/*' harness/Txn.java <bootstrap> <scenario> <name>
//
// "copy" is run by failover.py instead. Every scenario prints what it observed, one fact per line. Topics and ids start with <name>.

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.*;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.serialization.*;

public class Txn {
    static String bootstrap, name;
    static Admin admin;

    interface Action { void run() throws Exception; }

    public static void main(String[] args) throws Exception {
        bootstrap = args[0];
        name = args[2];
        admin = Admin.create(Map.<String, Object>of("bootstrap.servers", bootstrap));
        switch (args[1]) {
            case "visibility" -> visibility();
            case "interleaved" -> interleaved();
            case "fencing" -> fencing();
            case "offsets" -> offsets();
            case "times" -> times();
            case "timeout" -> timeout();
            case "refusals" -> refusals();
            case "many" -> many();
            case "compaction" -> compaction();
            case "beforeCrash" -> beforeCrash();
            case "afterCrash" -> afterCrash();
            case "copy" -> copy();
            default -> throw new IllegalArgumentException(args[1]);
        }
        System.out.flush();
        // Skips closing clients, which would abort what is meant to stay open.
        Runtime.getRuntime().halt(0);
    }

    static void say(String what, Object value) { System.out.println(what + ": " + value); }

    /** The outcome of an action: "ok" or the name of the exception. */
    static String attempt(Action action) {
        try {
            action.run();
            return "ok";
        } catch (Exception e) {
            Throwable t = e;
            while ((t instanceof ExecutionException || t.getClass() == KafkaException.class) && t.getCause() != null)
                t = t.getCause();
            return t.getClass().getSimpleName();
        }
    }

    static KafkaProducer<String, String> producer(String id, Object... settings) {
        Map<String, Object> p = new HashMap<>(Map.of(
            "bootstrap.servers", bootstrap, "transactional.id", name + id, "max.block.ms", 30000));
        for (int i = 0; i < settings.length; i += 2) p.put((String) settings[i], settings[i + 1]);
        return new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
    }

    static KafkaConsumer<String, String> consumer(String isolation, Object... settings) {
        Map<String, Object> p = new HashMap<>(Map.of(
            "bootstrap.servers", bootstrap, "isolation.level", isolation, "auto.offset.reset", "earliest",
            "enable.auto.commit", false, "default.api.timeout.ms", 20000));
        for (int i = 0; i < settings.length; i += 2) p.put((String) settings[i], settings[i + 1]);
        return new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer());
    }

    static TopicPartition topic(String suffix, int partitions) throws Exception {
        admin.createTopics(List.of(new NewTopic(name + suffix, partitions, (short) 1))).all().get();
        return new TopicPartition(name + suffix, 0);
    }

    static void send(Producer<String, String> p, TopicPartition tp, String... values) throws Exception {
        for (String v : values) p.send(new ProducerRecord<>(tp.topic(), tp.partition(), null, v));
        p.flush();
    }

    /** Offsets and values up to the end that this isolation level can see. */
    static String read(TopicPartition tp, String isolation) {
        try (var c = consumer(isolation)) {
            c.assign(List.of(tp));
            c.seekToBeginning(List.of(tp));
            long end = c.endOffsets(List.of(tp)).get(tp);
            var got = new ArrayList<String>();
            long deadline = System.currentTimeMillis() + 20000;
            while (c.position(tp) < end) {
                if (System.currentTimeMillis() > deadline) return "stuck at " + c.position(tp) + " after " + got;
                for (var r : c.poll(Duration.ofMillis(200))) got.add(r.offset() + "=" + r.value());
            }
            return String.join(" ", got) + " | end " + end;
        }
    }

    static void both(String when, TopicPartition tp) {
        say(when + ", committed", read(tp, "read_committed"));
        say(when + ", uncommitted", read(tp, "read_uncommitted"));
    }

    static void describe(String when, String id) throws Exception {
        try {
            var d = admin.describeTransactions(List.of(name + id)).description(name + id).get();
            // The end is confirmed first and written to the partitions after that.
            long deadline = System.currentTimeMillis() + 20000;
            while (d.state().toString().startsWith("Prepare") && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
                d = admin.describeTransactions(List.of(name + id)).description(name + id).get();
            }
            say(when + ", transaction", d.state() + " epoch " + d.producerEpoch() + " timeout "
                + d.transactionTimeoutMs() + " " + new TreeSet<>(d.topicPartitions().stream()
                    .map(Object::toString).toList())
                + " started " + d.transactionStartTimeMs().isPresent());
        } catch (ExecutionException e) {
            say(when + ", transaction", e.getCause().getClass().getSimpleName());
        }
    }

    static void producers(String when, TopicPartition tp) throws Exception {
        var found = admin.describeProducers(List.of(tp)).partitionResult(tp).get().activeProducers();
        say(when + ", producers", found.stream().map(p -> "epoch " + p.producerEpoch() + " sequence "
            + p.lastSequence() + " open from " + p.currentTransactionStartOffset()).sorted().toList());
    }

    /** Kafka confirms the end of a transaction before consumers can see it. */
    static void settled(TopicPartition tp) throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (end(tp, "read_committed") != end(tp, "read_uncommitted")) {
            if (System.currentTimeMillis() > deadline) throw new IllegalStateException("never settled: " + tp);
            Thread.sleep(20);
        }
    }

    static long end(TopicPartition tp, String isolation) {
        try (var c = consumer(isolation)) {
            return c.endOffsets(List.of(tp)).get(tp);
        }
    }

    static void visibility() throws Exception {
        var tp = topic("", 2);
        var other = new TopicPartition(tp.topic(), 1);
        var p = producer("a");
        describe("before", "a");
        p.initTransactions();
        describe("initialised", "a");
        p.beginTransaction();
        send(p, tp, "a", "b");
        both("open", tp);
        describe("open", "a");
        producers("open", tp);
        p.commitTransaction();
        settled(tp);
        both("committed", tp);
        describe("committed", "a");
        producers("committed", tp);
        p.beginTransaction();
        send(p, tp, "c");
        send(p, other, "x");
        p.abortTransaction();
        settled(tp);
        settled(other);
        both("aborted", tp);
        both("aborted elsewhere", other);
        describe("aborted", "a");
        p.beginTransaction();
        p.commitTransaction();
        p.beginTransaction();
        p.abortTransaction();
        describe("empty ones", "a");
        p.beginTransaction();
        send(p, tp, "d");
        p.commitTransaction();
        settled(tp);
        both("last", tp);
        describe("last", "a");
        var listed = admin.listTransactions().all().get().stream()
            .filter(t -> t.transactionalId().startsWith(name)).map(t -> t.transactionalId() + " " + t.state());
        say("listed", listed.toList());
        var none = new ListTransactionsOptions().filterStates(List.of(TransactionState.ONGOING));
        say("listed as ongoing", admin.listTransactions(none).all().get().stream()
            .filter(t -> t.transactionalId().startsWith(name)).toList());
    }

    static void interleaved() throws Exception {
        var tp = topic("", 1);
        var a = producer("a");
        var b = producer("b");
        a.initTransactions();
        b.initTransactions();
        a.beginTransaction();
        b.beginTransaction();
        send(a, tp, "a1");
        send(b, tp, "b1");
        send(a, tp, "a2");
        send(b, tp, "b2");
        b.commitTransaction();
        both("b committed", tp);
        b.beginTransaction();
        send(b, tp, "b3");
        a.abortTransaction();
        both("a aborted", tp);
        b.commitTransaction();
        a.beginTransaction();
        send(a, tp, "a3");
        a.commitTransaction();
        both("all done", tp);
        try (var c = consumer("read_committed")) {
            // From within the aborted transaction, where its first offset is not seen.
            c.assign(List.of(tp));
            c.seek(tp, 2);
            var first = new ArrayList<String>();
            while (first.size() < 3) for (var r : c.poll(Duration.ofSeconds(1))) first.add(r.value());
            say("from the middle", first);
        }
    }

    static void fencing() throws Exception {
        var tp = topic("", 1);
        var old = producer("a");
        old.initTransactions();
        old.beginTransaction();
        send(old, tp, "old");
        var young = producer("a");
        young.initTransactions();
        describe("taken over", "a");
        both("taken over", tp);
        say("old sends", attempt(() -> old.send(new ProducerRecord<>(tp.topic(), "late")).get()));
        say("old commits", attempt(old::commitTransaction));
        young.beginTransaction();
        send(young, tp, "young");
        young.commitTransaction();
        both("done", tp);
        var idle = producer("b");
        idle.initTransactions();
        var next = producer("b");
        next.initTransactions();
        describe("idle one replaced", "b");
        idle.beginTransaction();
        say("idle sends", attempt(() -> idle.send(new ProducerRecord<>(tp.topic(), "late")).get()));
        next.beginTransaction();
        send(next, tp, "next");
        admin.fenceProducers(List.of(name + "b")).all().get();
        say("fenced by an admin", attempt(next::commitTransaction));
        both("in the end", tp);
    }

    static void offsets() throws Exception {
        var in = topic("in", 1);
        var out = topic("out", 1);
        var p = producer("a");
        p.initTransactions();
        p.beginTransaction();
        send(p, in, "1", "2", "3");
        p.commitTransaction();
        var c = consumer("read_committed", "group.id", name + "g", "session.timeout.ms", 30000);
        c.subscribe(List.of(in.topic()));
        int n = 0;
        while (n < 3) n += c.poll(Duration.ofSeconds(1)).count();
        say("position", c.position(in));

        p.beginTransaction();
        send(p, out, "lost");
        p.sendOffsetsToTransaction(Map.of(in, new OffsetAndMetadata(2, "m1")), c.groupMetadata());
        say("pending", attempt(() -> c.committed(Set.of(in), Duration.ofSeconds(2))));
        describe("pending", "a");
        p.abortTransaction();
        say("aborted", c.committed(Set.of(in)).get(in));

        p.beginTransaction();
        send(p, out, "kept");
        p.sendOffsetsToTransaction(Map.of(in, new OffsetAndMetadata(3, "m2")), c.groupMetadata());
        p.commitTransaction();
        say("committed", c.committed(Set.of(in)).get(in).metadata() + " " + c.committed(Set.of(in)).get(in).offset());

        p.beginTransaction();
        var wrong = new ConsumerGroupMetadata(name + "g", 99, c.groupMetadata().memberId(), Optional.empty());
        say("wrong generation", attempt(() -> {
            p.sendOffsetsToTransaction(Map.of(in, new OffsetAndMetadata(1)), wrong);
            p.commitTransaction();
        }));
        say("then abort", attempt(p::abortTransaction));
        p.beginTransaction();
        var stranger = new ConsumerGroupMetadata(name + "g", c.groupMetadata().generationId(), "nobody", Optional.empty());
        say("wrong member", attempt(() -> {
            p.sendOffsetsToTransaction(Map.of(in, new OffsetAndMetadata(1)), stranger);
            p.commitTransaction();
        }));
        p.abortTransaction();
        p.beginTransaction();
        p.sendOffsetsToTransaction(Map.of(in, new OffsetAndMetadata(1)), new ConsumerGroupMetadata(name + "new"));
        p.commitTransaction();
        // The commit is confirmed before the group's partition hears of it. A consumer waits for that, whereas
        // the admin client leaves out what is pending.
        say("group without members", consumer("read_committed", "group.id", name + "new").committed(Set.of(in)).get(in).offset());
        say("first group", c.committed(Set.of(in)).get(in).offset());
        both("output", out);
    }

    static void times() throws Exception {
        var tp = topic("", 1);
        // The records are years old, and could be deleted at any time.
        var keep = new AlterConfigOp(new ConfigEntry("retention.ms", "-1"), AlterConfigOp.OpType.SET);
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, tp.topic());
        admin.incrementalAlterConfigs(Map.of(resource, List.of(keep))).all().get();
        var p = producer("a");
        p.initTransactions();
        for (int i = 0; i < 2; i++) {
            p.beginTransaction();
            p.send(new ProducerRecord<>(tp.topic(), 0, 1_700_000_000_000L + i, null, "v" + i)).get();
            p.commitTransaction();
        }
        p.beginTransaction();
        p.send(new ProducerRecord<>(tp.topic(), 0, 1_700_000_000_005L, null, "open")).get();
        for (var level : IsolationLevel.values()) {
            for (long t : new long[] {0, 1, 2, 5, 6}) {
                long time = 1_700_000_000_000L + t;
                say(level + " +" + t, list(tp, OffsetSpec.forTimestamp(time), level));
            }
            say(level + " max", list(tp, OffsetSpec.maxTimestamp(), level));
            say(level + " latest", list(tp, OffsetSpec.latest(), level));
        }
        p.abortTransaction();
        for (var level : IsolationLevel.values())
            say(level + " +5 when aborted", list(tp, OffsetSpec.forTimestamp(1_700_000_000_005L), level));
    }

    static String list(TopicPartition tp, OffsetSpec spec, IsolationLevel level) throws Exception {
        var found = admin.listOffsets(Map.of(tp, spec), new ListOffsetsOptions(level)).partitionResult(tp).get();
        long t = found.timestamp();
        return "offset " + found.offset() + " time " + (t > 1_700_000_001_000L ? "now" : Long.toString(t));
    }

    static void timeout() throws Exception {
        var tp = topic("", 1);
        var p = producer("a", "transaction.timeout.ms", 1000);
        p.initTransactions();
        p.beginTransaction();
        send(p, tp, "slow");
        long deadline = System.currentTimeMillis() + 60000;
        try (var c = consumer("read_committed")) {
            while (c.endOffsets(List.of(tp)).get(tp) == 0 && System.currentTimeMillis() < deadline) Thread.sleep(200);
        }
        both("timed out", tp);
        describe("timed out", "a");
        say("send", attempt(() -> p.send(new ProducerRecord<>(tp.topic(), "late")).get()));
        say("commit", attempt(p::commitTransaction));
        var next = producer("a");
        next.initTransactions();
        next.beginTransaction();
        send(next, tp, "next");
        next.commitTransaction();
        both("next one", tp);
        describe("next one", "a");
    }

    static void refusals() throws Exception {
        say("long timeout", attempt(() -> producer("a", "transaction.timeout.ms", 900001).initTransactions()));
        say("longest timeout", attempt(() -> producer("b", "transaction.timeout.ms", 900000).initTransactions()));
        var p = producer("c");
        p.initTransactions();
        p.beginTransaction();
        say("no such topic", attempt(() -> p.sendOffsetsToTransaction(
            Map.of(new TopicPartition(name + "none", 0), new OffsetAndMetadata(1)), new ConsumerGroupMetadata(name))));
        say("then abort", attempt(p::abortTransaction));
        describe("then", "c");
        var tp = topic("small", 1);
        var big = producer("d", "max.request.size", 3_000_000);
        big.initTransactions();
        big.beginTransaction();
        say("too large", attempt(() -> big.send(new ProducerRecord<>(tp.topic(), "x".repeat(2_000_000))).get()));
        say("commit after that", attempt(big::commitTransaction));
        say("abort after that", attempt(big::abortTransaction));
        big.beginTransaction();
        send(big, tp, "fine");
        big.commitTransaction();
        both("in the end", tp);
    }

    /** Many transactions over several partitions, every third one aborted, read while they are written. */
    static void many() throws Exception {
        topic("", 3);
        var tps = IntStream.range(0, 3).mapToObj(i -> new TopicPartition(name, i)).toList();
        var writers = new ArrayList<Thread>();
        var failures = Collections.synchronizedList(new ArrayList<String>());
        for (int w = 0; w < 3; w++) {
            String id = "w" + w;
            writers.add(new Thread(() -> {
                String result = attempt(() -> {
                    var p = producer(id, "linger.ms", 0);
                    p.initTransactions();
                    for (int i = 0; i < 100; i++) {
                        p.beginTransaction();
                        for (var tp : tps) for (int k = 0; k < 3; k++)
                            p.send(new ProducerRecord<>(name, tp.partition(), id, i + (i % 3 == 0 ? " aborted" : "")));
                        if (i % 3 == 0) { p.flush(); p.abortTransaction(); } else p.commitTransaction();
                    }
                });
                if (!result.equals("ok")) failures.add(id + " " + result);
            }));
        }
        writers.forEach(Thread::start);
        var seen = new TreeMap<String, List<String>>();
        int count = 0;
        try (var c = consumer("read_committed", "fetch.max.bytes", 5000)) {
            c.assign(tps);
            c.seekToBeginning(tps);
            long deadline = System.currentTimeMillis() + 60000;
            while (count < 3 * 66 * 9 && System.currentTimeMillis() < deadline) {
                for (var r : c.poll(Duration.ofMillis(200))) {
                    seen.computeIfAbsent(r.key() + " " + r.partition(), k -> new ArrayList<>()).add(r.value());
                    count++;
                }
            }
        }
        for (var w : writers) w.join();
        var expected = IntStream.range(0, 100).filter(i -> i % 3 != 0).boxed()
            .flatMap(i -> Stream.of(i, i, i)).map(Object::toString).toList();
        say("failures", failures);
        say("records", count);
        say("complete and in order", seen.size() == 9 && seen.values().stream().allMatch(expected::equals));
        for (var tp : tps) {
            var all = read(tp, "read_committed");
            say("aborted ones seen", all.contains("aborted"));
        }
    }

    static void put(Producer<String, String> p, TopicPartition tp, String... pairs) throws Exception {
        for (String pair : pairs) {
            var kv = pair.split("=");
            p.send(new ProducerRecord<>(tp.topic(), 0, kv[0], kv[1]));
        }
        p.flush();
    }

    /** Aborted records go, and count for nothing when looking for the newest of a key. */
    static void compaction() throws Exception {
        var settings = Map.of("cleanup.policy", "compact", "segment.ms", "100",
            "min.cleanable.dirty.ratio", "0.01", "delete.retention.ms", "100");
        admin.createTopics(List.of(new NewTopic(name, 1, (short) 1).configs(settings))).all().get();
        var tp = new TopicPartition(name, 0);
        var p = producer("a");
        p.initTransactions();
        p.beginTransaction();
        put(p, tp, "a=old", "b=kept");
        p.commitTransaction();
        p.beginTransaction();
        put(p, tp, "a=new");
        p.commitTransaction();
        p.beginTransaction();
        put(p, tp, "a=aborted", "b=aborted", "c=aborted");
        p.abortTransaction();
        String left = "";
        long deadline = System.currentTimeMillis() + 60000;
        // Goes on for a while, so that markers are removed as well.
        for (int i = 0; System.currentTimeMillis() < deadline; i++) {
            p.beginTransaction();
            put(p, tp, "end=" + i);
            p.commitTransaction();
            left = read(tp, "read_uncommitted");
            if (i >= 30 && !left.contains("aborted") && !left.contains("old")) break;
            Thread.sleep(200);
        }
        for (var level : List.of("read_uncommitted", "read_committed"))
            say(level, Stream.of(read(tp, level).split(" ")).filter(r -> r.matches("\\d+=(old|new|kept|aborted)")).toList());
        // An open transaction holds compaction back.
        p.beginTransaction();
        put(p, tp, "a=open");
        var other = producer("b");
        other.initTransactions();
        for (int i = 0; i < 10; i++) {
            other.beginTransaction();
            put(other, tp, "b=newer");
            other.commitTransaction();
            Thread.sleep(200);
        }
        say("b while a is open", Stream.of(read(tp, "read_uncommitted").split(" ")).filter(r -> r.endsWith("=newer")).count());
        p.abortTransaction();
        say("a in the end", Stream.of(read(tp, "read_committed").split(" ")).filter(r -> r.endsWith("=new")).toList());
    }

    static void beforeCrash() throws Exception {
        var tp = topic("", 1);
        var a = producer("a");
        a.initTransactions();
        a.beginTransaction();
        send(a, tp, "aborted");
        a.abortTransaction();
        a.beginTransaction();
        send(a, tp, "committed");
        a.sendOffsetsToTransaction(Map.of(tp, new OffsetAndMetadata(1)), new ConsumerGroupMetadata(name + "g"));
        a.commitTransaction();
        a.beginTransaction();
        send(a, tp, "open");
        a.sendOffsetsToTransaction(Map.of(tp, new OffsetAndMetadata(3)), new ConsumerGroupMetadata(name + "g"));
        both("before", tp);
        describe("before", "a");
    }

    static void afterCrash() throws Exception {
        var tp = new TopicPartition(name, 0);
        both("after", tp);
        describe("after", "a");
        producers("after", tp);
        var c = consumer("read_committed", "group.id", name + "g");
        say("offset still pending", attempt(() -> c.committed(Set.of(tp), Duration.ofSeconds(2))));
        var a = producer("a");
        a.initTransactions();
        both("taken over", tp);
        say("offset", c.committed(Set.of(tp)).get(tp).offset());
        a.beginTransaction();
        send(a, tp, "new");
        a.commitTransaction();
        both("in the end", tp);
        describe("in the end", "a");
    }

    static final int COPIED_PARTITIONS = 6;
    static volatile boolean writing = true, copying = true;
    static final java.util.concurrent.atomic.AtomicLong copied = new java.util.concurrent.atomic.AtomicLong();

    /**
     * Two members of a consumer group copy records from one topic to another, exactly once, while another
     * producer writes them. Prints how many it has copied, until a line on standard input ends it. Then every
     * record must have been copied once, in its order. Meant to run while nodes fail.
     */
    static void copy() throws Exception {
        var topics = Stream.of("in", "out").map(t -> new NewTopic(name + t, COPIED_PARTITIONS, (short) 3)).toList();
        admin.createTopics(topics).all().get();
        var written = new long[1];
        var refused = Collections.synchronizedList(new ArrayList<String>());
        var writer = new Thread(() -> {
            Map<String, Object> settings = Map.of("bootstrap.servers", bootstrap, "acks", "all");
            try (var p = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer())) {
                for (; writing; written[0]++) {
                    p.send(new ProducerRecord<>(name + "in", (int) (written[0] % COPIED_PARTITIONS), null, "" + written[0]),
                        (m, e) -> { if (e != null) refused.add(e.toString()); });
                    if (written[0] % 10 == 0) Thread.sleep(5);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
        writer.start();
        var troubles = Collections.synchronizedMap(new TreeMap<String, Integer>());
        var copiers = IntStream.range(0, 2).mapToObj(i -> new Thread(() -> {
            // A copier that cannot go on is replaced, as an application would be started again.
            while (copying) {
                try {
                    copier("copier" + i, troubles);
                } catch (Exception e) {
                    troubles.merge("replaced after " + e.getClass().getSimpleName(), 1, Integer::sum);
                }
            }
        })).toList();
        copiers.forEach(Thread::start);
        var ended = new Thread(() -> { try { System.in.read(); } catch (java.io.IOException e) { } writing = false; });
        ended.start();
        // The copiers may be far behind. Only what is missing once they have nothing left to do is lost.
        long before = -1, since = 0;
        while (writer.isAlive() || copied.get() < written[0]) {
            long now = copied.get();
            System.out.println("copied " + now);
            if (writer.isAlive() || now != before) since = System.currentTimeMillis();
            if (System.currentTimeMillis() - since > 60000) break;
            before = now;
            Thread.sleep(50);
        }
        // Whatever comes too often would come now.
        Thread.sleep(1000);
        copying = false;
        for (var c : copiers) c.join();
        long lost = 0, twice = 0, disordered = 0;
        for (int i = 0; i < COPIED_PARTITIONS; i++) {
            var seen = new HashSet<Long>();
            long last = -1;
            for (long v : values(new TopicPartition(name + "out", i))) {
                if (!seen.add(v)) twice++;
                else if (v < last) disordered++;
                last = Math.max(last, v);
            }
            for (long v = i; v < written[0]; v += COPIED_PARTITIONS) if (!seen.contains(v)) lost++;
        }
        say("troubles", troubles);
        say("refused", refused.size());
        say("written", written[0]);
        say("lost", lost);
        say("twice", twice);
        say("out of order", disordered);
    }

    static List<Long> values(TopicPartition tp) {
        try (var c = consumer("read_committed", "default.api.timeout.ms", 60000)) {
            c.assign(List.of(tp));
            c.seekToBeginning(List.of(tp));
            long end = c.endOffsets(List.of(tp)).get(tp);
            var got = new ArrayList<Long>();
            while (c.position(tp) < end) for (var r : c.poll(Duration.ofMillis(200))) got.add(Long.parseLong(r.value()));
            return got;
        }
    }

    static void copier(String id, Map<String, Integer> troubles) throws Exception {
        try (var p = producer(id, "transaction.timeout.ms", 10000, "max.block.ms", 60000);
             var c = consumer("read_committed", "group.id", name + "g", "session.timeout.ms", 10000,
                 "max.poll.records", 100, "default.api.timeout.ms", 60000)) {
            p.initTransactions();
            c.subscribe(List.of(name + "in"));
            while (copying) {
                var records = c.poll(Duration.ofMillis(100));
                if (records.isEmpty()) continue;
                try {
                    p.beginTransaction();
                    var next = new HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var r : records) {
                        p.send(new ProducerRecord<>(name + "out", r.partition(), null, r.value()));
                        next.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
                    }
                    p.sendOffsetsToTransaction(next, c.groupMetadata());
                    while (true) {
                        try {
                            p.commitTransaction();
                            break;
                        } catch (org.apache.kafka.common.errors.TimeoutException e) {
                            troubles.merge("commit repeated", 1, Integer::sum);
                        }
                    }
                    copied.addAndGet(records.count());
                } catch (org.apache.kafka.common.errors.ProducerFencedException
                         | org.apache.kafka.common.errors.InvalidProducerEpochException e) {
                    throw e;
                } catch (KafkaException e) {
                    troubles.merge("aborted after " + e.getClass().getSimpleName(), 1, Integer::sum);
                    p.abortTransaction();
                    // Back to what has been committed.
                    var committed = c.committed(c.assignment());
                    for (var tp : c.assignment()) {
                        var at = committed.get(tp);
                        if (at == null) c.seekToBeginning(List.of(tp)); else c.seek(tp, at);
                    }
                }
            }
        }
    }
}
