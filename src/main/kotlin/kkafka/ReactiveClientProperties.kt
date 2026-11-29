package kkafka

import java.time.Duration

data class ReactiveClientProperties(
    val pollTimeout: Duration = Duration.ofSeconds(1),
    val commitBatchSize: Int = 5,
    val commitInterval: Duration = Duration.ofSeconds(5),
) {
    init {
        requirePositiveMillis("pollTimeout", pollTimeout)
        require(commitBatchSize >= 0) { "commitBatchSize must be non-negative" }
        requirePositiveMillis("commitInterval", commitInterval)
    }

    private fun requirePositiveMillis(name: String, duration: Duration) {
        require(duration in Duration.ofMillis(1)..Duration.ofMillis(Long.MAX_VALUE) && duration.nano % 1_000_000 == 0) {
            "$name must be a positive whole number of milliseconds representable as a Long"
        }
    }
}
