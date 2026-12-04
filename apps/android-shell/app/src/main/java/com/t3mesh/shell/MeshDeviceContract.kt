package com.t3mesh.shell

object MeshDeviceContract {
    val capabilities = listOf(
        "device.status",
        "device.notify",
        "device.confirm",
        "device.clipboard.read",
        "device.photo.capture",
        "device.file.pick",
    )

    fun parseSseData(lines: Sequence<String>): List<String> {
        val events = mutableListOf<String>()
        var data: StringBuilder? = null
        for (line in lines) {
            when {
                line.startsWith("data:") -> {
                    if (data == null) data = StringBuilder() else data!!.append('\n')
                    data!!.append(line.removePrefix("data:").trimStart())
                }
                line.isEmpty() -> {
                    data?.takeIf { it.isNotEmpty() }?.let { events.add(it.toString()) }
                    data = null
                }
            }
        }
        data?.takeIf { it.isNotEmpty() }?.let { events.add(it.toString()) }
        return events
    }
}

class CommandIdLedger(initialIds: List<String> = emptyList(), private val capacity: Int = 256) {
    private val ids = LinkedHashSet(initialIds.takeLast(capacity))
    @Synchronized fun contains(id: String): Boolean = id in ids
    @Synchronized fun record(id: String) {
        ids.remove(id)
        ids.add(id)
        while (ids.size > capacity) ids.remove(ids.first())
    }
    @Synchronized fun snapshot(): List<String> = ids.toList()
}
