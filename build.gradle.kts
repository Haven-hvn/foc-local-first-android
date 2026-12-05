plugins {
    alias(libs.plugins.android.library) apply false
    alias(libs.plugins.kotlin.android) apply false
    alias(libs.plugins.vanniktech.maven.publish) apply false
}

allprojects {
    group = "io.github.haven-hvn"
    version = "0.8.0"
}

subprojects {
    plugins.withId("signing") {
        extensions.configure<org.gradle.plugins.signing.SigningExtension> {
            useGpgCmd()
        }
        // Allow local `./gradlew publishToMavenLocal` without a GPG key while keeping
        // Maven Central releases strictly signed.
        tasks.withType<org.gradle.plugins.signing.Sign>().configureEach {
            val requested = gradle.startParameter.taskNames
            val wantsMavenCentral = requested.any { it.contains("MavenCentral", ignoreCase = true) }
            if (!wantsMavenCentral && requested.any { it.contains("MavenLocal", ignoreCase = true) }) {
                enabled = false
            }
        }
    }
}
