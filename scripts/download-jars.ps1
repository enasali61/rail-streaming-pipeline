$dest = "flume\lib"; New-Item -ItemType Directory -Force $dest | Out-Null
$base = "https://repo1.maven.org/maven2"
$jars = @(
 "org/apache/hadoop/hadoop-common/2.7.3/hadoop-common-2.7.3.jar",
 "org/apache/hadoop/hadoop-hdfs/2.7.3/hadoop-hdfs-2.7.3.jar",
 "org/apache/hadoop/hadoop-auth/2.7.3/hadoop-auth-2.7.3.jar",
 "org/apache/hadoop/hadoop-annotations/2.7.3/hadoop-annotations-2.7.3.jar",
 "org/apache/htrace/htrace-core/3.1.0-incubating/htrace-core-3.1.0-incubating.jar",
 "commons-io/commons-io/2.4/commons-io-2.4.jar",
 "commons-configuration/commons-configuration/1.6/commons-configuration-1.6.jar",
 "org/apache/kafka/kafka-clients/0.11.0.0/kafka-clients-0.11.0.0.jar"
)
foreach ($j in $jars) {
  $f = Split-Path $j -Leaf
  if (-not (Test-Path "$dest\$f")) { Invoke-WebRequest "$base/$j" -OutFile "$dest\$f" }
}