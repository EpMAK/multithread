package ru.utmn.ermakov.multithread2;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import org.junit.jupiter.api.Test;

class Multithread2ApplicationTests {

    @Test
    void mainRunsWithoutExceptions() {
        assertDoesNotThrow(() -> Multithread2Application.main(new String[0]));
    }
}
