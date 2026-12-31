package com.github.mytv.music.playback

import androidx.media3.common.C
import androidx.media3.common.Player
import com.github.mytv.music.AppLog
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch

/**
 * 普通播放队列相邻曲目预取协调器（与交叉淡化开关彻底解耦）。
 *
 * 职责与硬约束：
 * - 当前曲目稳定播放后，按严格串行（并发 = 1）依次预备「下一首 → 上一首」；
 * - 连续切歌 250ms 防抖，队列编辑/切网/换音质/换随机循环时立刻作废在途任务并释放过时内存预缓冲与 DRM 槽位；
 * - 单曲循环（`REPEAT_MODE_ONE`）时不发起无意义预取；
 * - 按单个目标维度记录已完成与失败退避状态，绝不会因为下一首处于退避期而反复重跑已就绪的上一首。
 */
internal class QueuePrefetcher(
    private val scope: CoroutineScope,
    private val revision: PrefetchRevision,
    private val debounceMs: Long = DEFAULT_DEBOUNCE_MS,
    private val retryBackoffMs: Long = DEFAULT_RETRY_BACKOFF_MS,
    private val clock: () -> Long = System::currentTimeMillis,
    private val onRetainKeys: (Set<String>) -> Unit = {},
    private val prepareTarget: suspend (Target, Long) -> Boolean,
) {
    enum class Role { Next, Prev }

    data class Target(
        val index: Int,
        val trackId: String,
        val songKey: String,
        val alreadyResolved: Boolean,
        val role: Role,
    )

    data class Plan(
        val queueId: Int,
        val currentKey: String,
        val targets: List<Target>,
    )

    private data class FailureKey(val queueId: Int, val trackId: String)

    private var activePlan: Plan? = null
    private var lastRetainedKeys: Set<String>? = null
    private var job: Job? = null
    private val failedAt = HashMap<FailureKey, Long>()
    private val completedTargetKeys = HashSet<String>()

    /** 按最新队列状态安排相邻曲目预备；已完成或均在退避期内的目标不重复启动协程。 */
    fun schedule(plan: Plan) {
        val keepKeys = buildSet {
            if (plan.currentKey.isNotBlank()) add(plan.currentKey)
            plan.targets.forEach { if (it.songKey.isNotBlank()) add(it.songKey) }
        }
        if (keepKeys != lastRetainedKeys) {
            lastRetainedKeys = keepKeys
            onRetainKeys(keepKeys)
        }

        if (plan.targets.isEmpty()) {
            cancelCurrentJob()
            activePlan = plan
            return
        }
        if (activePlan == plan && job?.isActive == true) {
            return
        }
        val now = clock()
        val hasActionableTarget = plan.targets.any { target ->
            val targetKey = targetKey(plan.queueId, target)
            if (targetKey in completedTargetKeys) return@any false
            val lastFail = failedAt[FailureKey(plan.queueId, target.trackId)]
            lastFail == null || now - lastFail >= retryBackoffMs
        }
        if (!hasActionableTarget) {
            activePlan = plan
            return
        }

        cancelCurrentJob()
        activePlan = plan
        val snapshot = revision.snapshot()
        job = scope.launch {
            if (debounceMs > 0L) delay(debounceMs)
            if (!revision.isCurrent(snapshot)) return@launch
            for (target in plan.targets) {
                if (!revision.isCurrent(snapshot)) return@launch
                val targetKey = targetKey(plan.queueId, target)
                if (targetKey in completedTargetKeys) continue
                val failKey = FailureKey(plan.queueId, target.trackId)
                val lastFail = failedAt[failKey]
                val currentMs = clock()
                if (lastFail != null && currentMs - lastFail < retryBackoffMs) continue
                val ok = try {
                    prepareTarget(target, snapshot)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    AppLog.w(TAG, "相邻曲目预备异常(${target.role}) ${target.songKey}: ${e.message?.take(100)}")
                    false
                }
                if (!revision.isCurrent(snapshot)) return@launch
                if (ok) {
                    failedAt.remove(failKey)
                    if (completedTargetKeys.size > MAX_COMPLETED_KEYS) completedTargetKeys.clear()
                    completedTargetKeys += targetKey
                } else {
                    failedAt[failKey] = clock()
                }
            }
        }
    }

    /** 队列变更、切网、换音质或清空队列时作废当前代次并中止在途预取。 */
    fun invalidate(clearPreloads: Boolean = false) {
        revision.invalidate()
        cancelCurrentJob()
        activePlan = null
        completedTargetKeys.clear()
        failedAt.clear()
        if (clearPreloads) {
            lastRetainedKeys = emptySet()
            onRetainKeys(emptySet())
        }
    }

    /** 某首曲目播放失败换源后清掉它的完成记录，允许重新预备。 */
    fun invalidateTrack(trackKey: String) {
        completedTargetKeys.removeAll { it.contains(":$trackKey:") }
        failedAt.entries.removeAll { it.key.trackId == trackKey }
        if (activePlan?.targets?.any { it.songKey == trackKey || it.trackId == trackKey } == true) {
            activePlan = null
        }
    }

    private fun cancelCurrentJob() {
        job?.cancel()
        job = null
    }

    private fun targetKey(queueId: Int, target: Target): String =
        "$queueId:${target.index}:${target.trackId}:${target.songKey}:${target.alreadyResolved}"

    companion object {
        private const val TAG = "QueuePrefetch"
        const val DEFAULT_DEBOUNCE_MS = 250L
        const val DEFAULT_RETRY_BACKOFF_MS = 4_000L
        private const val MAX_COMPLETED_KEYS = 64

        /**
         * 计算队列中「下一首 / 上一首」下标，与 [Player] 的随机顺序与循环模式保持一致。
         * 单曲循环返回空表；去重避免 1~2 首队列里下一首与上一首指向同一首。
         */
        fun adjacentTargets(
            itemCount: Int,
            currentIndex: Int,
            nextMediaItemIndex: Int,
            previousMediaItemIndex: Int,
            repeatMode: Int,
        ): List<Pair<Role, Int>> {
            if (itemCount <= 1 || currentIndex !in 0 until itemCount) return emptyList()
            if (repeatMode == Player.REPEAT_MODE_ONE) return emptyList()
            val resolvedNext = when {
                nextMediaItemIndex in 0 until itemCount && nextMediaItemIndex != currentIndex -> nextMediaItemIndex
                repeatMode == Player.REPEAT_MODE_ALL -> (currentIndex + 1) % itemCount
                else -> C.INDEX_UNSET
            }
            val resolvedPrev = when {
                previousMediaItemIndex in 0 until itemCount && previousMediaItemIndex != currentIndex -> previousMediaItemIndex
                repeatMode == Player.REPEAT_MODE_ALL -> (currentIndex - 1 + itemCount) % itemCount
                else -> C.INDEX_UNSET
            }
            return buildList(2) {
                if (resolvedNext != C.INDEX_UNSET) add(Role.Next to resolvedNext)
                if (resolvedPrev != C.INDEX_UNSET && resolvedPrev != resolvedNext) add(Role.Prev to resolvedPrev)
            }
        }
    }
}
