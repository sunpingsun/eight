package com.example.task

/**
 * Data model for Environment Data
 * Based on requirements:
 * - monitor temperature
 * - id
 */
case class EnvironmentData(
    id: Int,
    temperature: Double,
    timestamp: String // Keeping as String for now as output format is specific "yyyy-MM-dd HH:mm:ss", likely input is similar or long
)
