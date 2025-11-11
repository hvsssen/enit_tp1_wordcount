package tn.enit.tp1;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class PaymentHomeworkMapper extends Mapper<Object, Text, Text, IntWritable> {

    private final static IntWritable one = new IntWritable(1);
    private Text keyOut = new Text();

    @Override
    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        // Skip empty lines
        if (line.trim().isEmpty()) return;

        // Split by tab
        String[] fields = line.split("\t");

        // Check we have at least 6 columns
        if (fields.length >= 6) {
            // Count by city
            keyOut.set("CITY_" + fields[2]);
            context.write(keyOut, one);

            // Count by payment method
            keyOut.set("PAYMENT_" + fields[5]);
            context.write(keyOut, one);
        }
    }
}
