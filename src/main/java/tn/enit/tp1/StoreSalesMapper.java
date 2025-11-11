package tn.enit.tp1;

import java.io.IOException;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class StoreSalesMapper extends Mapper<Object, Text, Text, DoubleWritable> {

    private Text storeName = new Text();
    private DoubleWritable saleAmount = new DoubleWritable();

    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        // Skip empty lines or headers
        if(line.trim().isEmpty() || line.startsWith("Copy")) return;

        String[] fields = line.split("\t");
        if(fields.length >= 6) {
            storeName.set(fields[2]); // store/magasin name is field 2 (3rd column)
            try {
                double amount = Double.parseDouble(fields[4]); // sales amount is field 4 (5th column)
                saleAmount.set(amount);
                context.write(storeName, saleAmount);
            } catch(NumberFormatException e) {
                // skip invalid numbers
            }
        }
    }
}
