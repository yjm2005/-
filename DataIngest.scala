import org.apache.hadoop.hbase._
import org.apache.hadoop.hbase.client._
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import scala.io.Source
import scala.collection.JavaConverters._

object DataIngest {
  def generateRowKey(userId: String, timestamp: Long): String = {
    val salt = (userId.hashCode % 100 + 100) % 100
    val saltPrefix = f"$salt%02d"
    val reverseTs = Long.MaxValue - timestamp
    s"${saltPrefix}|${userId}_$reverseTs"
  }

  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      println("Usage: java -jar HBaseIngest.jar DataIngest <hdfs_path_to_u.data>")
      System.exit(1)
    }
    val hdfsPath = args(0)

    val conf = HBaseConfiguration.create()
    val connection = ConnectionFactory.createConnection(conf)
    val table = connection.getTable(TableName.valueOf("user_action"))

    val fs = FileSystem.get(new Configuration())
    val stream = fs.open(new Path(hdfsPath))
    val lines = Source.fromInputStream(stream).getLines()

    var puts = List.empty[Put]
    var count = 0

    for (line <- lines) {
      val parts = line.split("\t")
      if (parts.length >= 4) {
        val userId = parts(0)
        val adId = parts(1)
        val rating = parts(2).toFloat
        val timestamp = parts(3).toLong

        val actionType = rating match {
          case r if r >= 4.0f => "click"
          case r if r >= 2.0f => "view"
          case _ => "close"
        }

        val rowKey = generateRowKey(userId, timestamp)
        val put = new Put(Bytes.toBytes(rowKey))
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("userId"), Bytes.toBytes(userId))
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("action_type"), Bytes.toBytes(actionType))
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("ad_id"), Bytes.toBytes(adId))
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("timestamp"), Bytes.toBytes(timestamp))
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("duration"), Bytes.toBytes(0L))
        puts = put :: puts

        if (puts.size >= 500) {
          table.put(puts.asJava)
          puts = Nil
        }
        count += 1
      }
    }
    if (puts.nonEmpty) table.put(puts.asJava)
    stream.close()
    table.close()
    connection.close()
    println(s"导入完成，共 $count 条记录")
  }
}

