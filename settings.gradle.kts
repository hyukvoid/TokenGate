plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "tokengate"

include("gateway-api")
include("billing-worker")
include("mock-llm")
