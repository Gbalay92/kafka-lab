package com.gonzalobalay.kafkalab.event;

import tools.jackson.databind.json.JsonMapper;

public final class EventJson {

    public static final JsonMapper MAPPER = JsonMapper.builder().build();

    private EventJson() {
    }
}