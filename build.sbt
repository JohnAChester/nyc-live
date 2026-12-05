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
