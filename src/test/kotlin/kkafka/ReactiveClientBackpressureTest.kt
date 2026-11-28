package kkafka

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.mock
import org.mockito.kotlin.timeout
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import reactor.test.StepVerifier
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ReactiveClientBackpressureTest {
    @Test
    fun `should keep polling paused partitions until demand returns`() {
        val partition = TopicPartition("topic", 0)
        val newPartition = TopicPartition("topic", 1)
        val consumer = mock<KafkaConsumer<String, String>>()
        val assigned = mutableSetOf(partition)
        val paused = mutableSetOf<TopicPartition>()
        val polledWhilePaused = CountDownLatch(2)
        var nextOffset = 0L
        lateinit var listener: ConsumerRebalanceListener

        doAnswer {
            listener = it.getArgument(1)
            null
        }.whenever(consumer).subscribe(any<Collection<String>>(), any<ConsumerRebalanceListener>())
        whenever(consumer.assignment()).thenAnswer { assigned.toSet() }
        whenever(consumer.paused()).thenAnswer { paused.toSet() }
        doAnswer {
            paused.addAll(it.getArgument<Collection<TopicPartition>>(0))
            null
        }.whenever(consumer).pause(any())
        doAnswer {
            paused.removeAll(it.getArgument<Collection<TopicPartition>>(0).toSet())
            null
        }.whenever(consumer).resume(any())
        whenever(consumer.poll(any<Duration>())).thenAnswer {
            if (partition in paused) {
                if (assigned.add(newPartition)) {
                    listener.onPartitionsAssigned(listOf(newPartition))
                    assertTrue(newPartition in paused)
                }
                polledWhilePaused.countDown()
                ConsumerRecords.empty<String, String>()
            } else {
                val record = ConsumerRecord("topic", 0, nextOffset++, "key", "value")
                ConsumerRecords(mapOf(partition to listOf(record)), emptyMap())
            }
        }

        val client = ReactiveClient(consumer, listOf("topic"))
        StepVerifier
            .create(client.start().map { it.iterator().next().offset() }, 0)
            .then { assertTrue(polledWhilePaused.await(8, TimeUnit.SECONDS)) }
            .thenRequest(2)
            .expectNext(0L, 1L)
            .thenCancel()
            .verify(Duration.ofSeconds(12))
        verify(consumer, timeout(5000)).close()
    }
}
