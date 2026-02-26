package com.example.task

/**
 * Data model for Change Record
 * Based on requirements:
 * - change_machine_id (int)
 * - last_machine_state (varchar)
 * - current_machine_state (implied)
 */
case class ChangeRecord(
    change_machine_id: Int,
    last_machine_state: String,
    current_machine_state: String, // Also often named 'machine_state' or 'state'
    change_record_id: String,
    change_start_time: String // or timestamp
)
