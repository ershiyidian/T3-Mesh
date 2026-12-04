package com.t3mesh.shell

import org.junit.Assert.assertEquals
import org.junit.Test

class MeshDeviceContractTest {
    @Test fun capabilitiesMatchServerSchema() {
        assertEquals(
            listOf("device.status", "device.notify", "device.confirm", "device.clipboard.read", "device.photo.capture", "device.file.pick"),
            MeshDeviceContract.capabilities,
        )
    }

    @Test fun parsesSseFramesAndIgnoresComments() {
        assertEquals(
            listOf("{\"commandId\":\"one\"}", "{\"commandId\":\"two\"}"),
            MeshDeviceContract.parseSseData(sequenceOf(": connected", "", "event: command", "data: {\"commandId\":\"one\"}", "", ": ping", "", "data: {\"commandId\":\"two\"}", "")),
        )
    }

    @Test fun commandLedgerDeduplicatesAndEvictsOldestIds() {
        val ledger = CommandIdLedger(capacity = 2)
        ledger.record("a")
        ledger.record("b")
        ledger.record("a")
        ledger.record("c")
        assertEquals(false, ledger.contains("b"))
        assertEquals(true, ledger.contains("a"))
        assertEquals(listOf("a", "c"), ledger.snapshot())
    }
}
