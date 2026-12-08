package com.tanay.jredis.store;

/**
 * Supported Redis value data types.
 */
public enum ValueType {
    STRING("string"),
    LIST("list"),
    HASH("hash"),
    SET("set");

    private final String redisName;

    ValueType(String redisName) {
        this.redisName = redisName;
    }

    public String redisName() {
        return redisName;
    }
}
