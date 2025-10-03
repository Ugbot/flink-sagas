package com.evoura.assertions;

import org.opentest4j.AssertionFailedError;

public class AssertionsWithTimeout {
  public static void assertBeforeTimeout(Assertion assertion, long timeoutMillis) {
    long startTime = System.currentTimeMillis();

    AssertionFailedError lastError =
        new AssertionFailedError("No assertion error thrown within timeout");
    while (System.currentTimeMillis() - startTime < timeoutMillis) {
      try {
        assertion.assertThat();
        return;
      } catch (AssertionFailedError ex) {
        lastError = ex;
      }
    }

    throw lastError;
  }

  public static void assertUntilTimeout(Assertion assertion, long timeoutMillis) {
    long startTime = System.currentTimeMillis();

    AssertionFailedError lastError = null;
    while (System.currentTimeMillis() - startTime < timeoutMillis) {
      try {
        assertion.assertThat();
        lastError = null;
      } catch (AssertionFailedError ex) {
        lastError = ex;
      }
    }

    if (lastError == null) {
      return;
    }

    throw lastError;
  }

  @FunctionalInterface
  public interface Assertion {
    void assertThat() throws AssertionFailedError;
  }
}
