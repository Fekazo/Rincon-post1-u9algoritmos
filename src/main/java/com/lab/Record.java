package com.lab;

import java.util.Map;

public record Record(String id, String rawData, Map<String, String> metadata) {}