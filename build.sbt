name := "stationalerts"
version := "0.1-SNAPSHOT"
scalaVersion := "2.13.18"
val sparkVersion = "4.3.0"
// "provided": spark-submit supplies Spark at run time, so it is not packed into the jar.
// Structured Streaming is part of spark-sql.
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-mllib" % sparkVersion % "provided",
)
scalacOptions ++= Seq("-deprecation")
// Unit tests (sbt test); not packed into the jar
libraryDependencies += "org.scalameta" %% "munit" % "1.1.1" % Test
// Spark's own JVM options (spark-submit adds them; the tests that start Spark need them too)
Test / fork := true
Test / javaOptions ++= Seq("java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
  "java.util", "java.util.concurrent", "java.util.concurrent.atomic").map(p => s"--add-opens=java.base/$p=ALL-UNNAMED") ++
  Seq("sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar")
    .map(p => s"--add-opens=java.base/$p=ALL-UNNAMED")
// Windows: hadoop.dll, as in run.cmd
Test / javaOptions ++= sys.env.get("HADOOP_HOME").map(h => s"-Djava.library.path=$h/bin").toSeq
