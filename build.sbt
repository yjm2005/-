name := "HBaseIngest"
version := "1.0"
scalaVersion := "2.11.12"  

libraryDependencies ++= Seq(
  "org.apache.hbase" % "hbase-client" % "2.2.2",
  "org.apache.hbase" % "hbase-common" % "2.2.2",
  "org.apache.hbase" % "hbase-server" % "2.2.2",
  "org.apache.hadoop" % "hadoop-common" % "3.1.3"
)

