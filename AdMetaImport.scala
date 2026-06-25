import org.apache.hadoop.hbase._
import org.apache.hadoop.hbase.client._
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import scala.io.Source
import scala.collection.JavaConverters._

object AdMetaImport {
  val genres = Array("unknown","Action","Adventure","Animation","Children's","Comedy",
                     "Crime","Documentary","Drama","Fantasy","Film-Noir","Horror",
                     "Musical","Mystery","Romance","Sci-Fi","Thriller","War","Western")

  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      println("Usage: java -jar HBaseIngest.jar AdMetaImport <hdfs_path_to_u.item>")
      System.exit(1)
    }
    val hdfsPath = args(0)

    val conf = HBaseConfiguration.create()
    val connection = ConnectionFactory.createConnection(conf)
    val table = connection.getTable(TableName.valueOf("ad_meta"))

    val fs = FileSystem.get(new Configuration())
    val stream = fs.open(new Path(hdfsPath))
    val lines = Source.fromInputStream(stream).getLines()

    var puts = List.empty[Put]
    var count = 0

    for (line <- lines) {
      val parts = line.split("\\|")
      if (parts.length >= 5) {
        val adId = parts(0)
        val title = parts(1)
        val keywordBuilder = new StringBuilder
        for (i <- 0 until 19 if i+5 < parts.length) {
          if (parts(i+5) == "1") {
            if (keywordBuilder.nonEmpty) keywordBuilder.append(",")
            keywordBuilder.append(genres(i))
          }
        }
        val keywords = keywordBuilder.toString()
        val put = new Put(Bytes.toBytes(adId))
        put.addColumn(Bytes.toBytes("base"), Bytes.toBytes("title"), Bytes.toBytes(title))
        put.addColumn(Bytes.toBytes("base"), Bytes.toBytes("advertiser"), Bytes.toBytes(s"AD_$adId"))
        put.addColumn(Bytes.toBytes("base"), Bytes.toBytes("keywords"), Bytes.toBytes(keywords))
        put.addColumn(Bytes.toBytes("base"), Bytes.toBytes("budget"), Bytes.toBytes(1000))
        put.addColumn(Bytes.toBytes("target"), Bytes.toBytes("target_interests"), Bytes.toBytes(keywords))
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
    println(s"广告元数据导入完成，共 $count 条")
  }
}

