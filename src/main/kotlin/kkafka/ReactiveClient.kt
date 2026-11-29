package kkafka

import kkafka.log.Log
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import reactor.core.Disposables
import reactor.core.publisher.Flux
import reactor.core.publisher.FluxSink
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class ReactiveClient<K, V>(
    private val consumer: KafkaConsumer<K, V>,
    private val topics: Collection<String>,
    private val properties: ReactiveClientProperties,
) {
    constructor(consumer: KafkaConsumer<K, V>, topics: Collection<String>) : this(consumer, topics, ReactiveClientProperties())

    constructor(configProperties: Map<String, Any>, topics: Collection<String>) : this(configProperties, topics, ReactiveClientProperties())

    constructor(
        configProperties: Map<String, Any>,
        topics: Collection<String>,
        properties: ReactiveClientProperties,
    ) : this(
        KafkaConsumer(configProperties),
        topics,
        properties,
    )

    companion object : Log

    private enum class Lifecycle {
        NEW,
        STARTED,
        STOPPED,
    }

    private val lifecycle = AtomicReference(Lifecycle.NEW)
    private val state: OffsetState<K, V> = OffsetState()
    private val isPaused = AtomicBoolean(false)
    private var pausedForBackpressure = false // Accessed only on the consumer scheduler.

    val scheduler: Scheduler = Schedulers.newSingle("groupIdScheduler")

    /** Starts Kafka work on the first subscription. Each client instance accepts one subscription. */
    fun start(): Flux<ConsumerRecords<K, V>> =
        Flux.defer {
            if (lifecycle.compareAndSet(Lifecycle.NEW, Lifecycle.STARTED)) {
                consume()
            } else {
                Flux.error(IllegalStateException("ReactiveClient accepts only one subscription"))
            }
        }

    private fun consume(): Flux<ConsumerRecords<K, V>> =
        Flux
            .create({ sink: FluxSink<ConsumerRecords<K, V>> ->
                val tasks = Disposables.composite()
                scheduler.schedule {
                    if (sink.isCancelled) return@schedule

                    runCatching {
                        consumer.listTopics()
                        if (sink.isCancelled) return@schedule
                        log.info("subscribe topics: $topics")
                        consumer.subscribe(topics, RebalanceListener())
                        tasks.add(
                            scheduler.schedulePeriodically(
                                { poll(sink) },
                                0,
                                properties.pollTimeout.toMillis(),
                                TimeUnit.MILLISECONDS,
                            ),
                        )
                        tasks.add(
                            scheduler.schedulePeriodically(
                                commitEvent(),
                                properties.commitInterval.toMillis(),
                                properties.commitInterval.toMillis(),
                                TimeUnit.MILLISECONDS,
                            ),
                        )
                    }.onFailure { sink.error(it) }
                }

                // Queue cleanup behind startup and any consumer operation already in progress.
                sink.onDispose {
                    if (lifecycle.compareAndSet(Lifecycle.STARTED, Lifecycle.STOPPED)) {
                        scheduler.schedule {
                            tasks.dispose()
                            try {
                                consumer.close()
                            } finally {
                                scheduler.dispose()
                            }
                        }
                    }
                }
            }, FluxSink.OverflowStrategy.ERROR)
            .doOnError { log.error("Kafka consumer failed", it) }
            .publishOn(Schedulers.boundedElastic(), 1)

    private fun poll(sink: FluxSink<ConsumerRecords<K, V>>) {
        if (lifecycle.get() == Lifecycle.STOPPED || sink.isCancelled) return

        runCatching {
            pausedForBackpressure = sink.requestedFromDownstream() == 0L
            updateFetchPause()

            // Poll even while fetching is paused to service the consumer group.
            val records = consumer.poll(properties.pollTimeout)
            if (!records.isEmpty && !sink.isCancelled) {
                check(sink.requestedFromDownstream() > 0) {
                    "Kafka returned records while delivery was backpressured"
                }
                log.debug("Emitting ${records.count()}")
                state.consumeOffset(records)
                sink.next(records)
                pausedForBackpressure = sink.requestedFromDownstream() == 0L
            }
        }.onFailure { sink.error(it) }
    }

    fun ack(topicPartition: TopicPartition, offset: Long) {
        log.debug("ack: t: ${topicPartition.topic()} p: ${topicPartition.partition()} o: $offset")
        val currentOffsetsToCommitCount = state.ack(topicPartition, offset)
        log.debug("getOffsetsToCommitCount: $currentOffsetsToCommitCount")
        if (properties.commitBatchSize > 0 && currentOffsetsToCommitCount >= properties.commitBatchSize) {
            commit()
        }
    }

    fun commit() {
        scheduleWhileOpen(commitEvent())
    }

    fun pause() {
        scheduleWhileOpen(pauseEvent())
    }

    fun resume() {
        scheduleWhileOpen(resumeEvent())
    }

    private fun scheduleWhileOpen(task: Runnable) {
        if (lifecycle.get() == Lifecycle.STOPPED) return
        try {
            scheduler.schedule { if (lifecycle.get() != Lifecycle.STOPPED) task.run() }
        } catch (error: RejectedExecutionException) {
            if (lifecycle.get() != Lifecycle.STOPPED) throw error
        }
    }

    private fun commitEvent(): Runnable =
        Runnable {
            if (lifecycle.get() == Lifecycle.STOPPED) return@Runnable
            log.debug("commit event try getOffsetsToCommit")
            val commitBatch = state.getOffsetsToCommit()
            log.debug("try async commit: {}", commitBatch)
            if (commitBatch.batchSize == 0) {
                return@Runnable
            }
            try {
                consumer.commitAsync(commitBatch.offsetsToCommit) { offsets, error ->
                    log.debug("Async commit finished")
                    if (error != null) {
                        state.restoreOffsets(commitBatch)
                        log.error("error during committing: $offsets. error.message: ${error.message}", error)
                    } else {
                        state.releaseOffsets(commitBatch.batchSize)
                        log.debug("Async commit success")
                    }
                }
            } catch (error: Throwable) {
                state.restoreOffsets(commitBatch)
                log.error("error during committing", error)
            }
        }

    private fun pauseEvent(): Runnable =
        Runnable {
            if (isPaused.compareAndSet(false, true)) {
                log.warn("pause consumer")
                updateFetchPause()
            }
        }

    private fun resumeEvent(): Runnable =
        Runnable {
            if (isPaused.compareAndSet(true, false)) {
                log.info("resume consumer")
                updateFetchPause()
            }
        }

    private fun shouldPauseFetching(): Boolean = isPaused.get() || pausedForBackpressure

    private fun updateFetchPause() {
        val assigned = consumer.assignment()
        val paused = consumer.paused()
        if (shouldPauseFetching()) {
            val toPause = assigned - paused
            if (toPause.isNotEmpty()) consumer.pause(toPause)
        } else {
            val toResume = assigned intersect paused
            if (toResume.isNotEmpty()) consumer.resume(toResume)
        }
    }

    inner class RebalanceListener : ConsumerRebalanceListener {
        override fun onPartitionsRevoked(partitions: MutableCollection<TopicPartition>) {
            while (state.getRecordsInProgress() > 0) {
                Thread.sleep(1000)
            }
            log.info("onPartitionsRevoked: $partitions")
        }

        override fun onPartitionsAssigned(partitions: MutableCollection<TopicPartition>) {
            log.info("onPartitionsAssigned: $partitions")
            if (shouldPauseFetching()) {
                log.info("pause topic partitions: [$partitions]")
                consumer.pause(partitions)
            }
        }

        override fun onPartitionsLost(partitions: MutableCollection<TopicPartition>) {
            super.onPartitionsLost(partitions)
        }
    }
}
