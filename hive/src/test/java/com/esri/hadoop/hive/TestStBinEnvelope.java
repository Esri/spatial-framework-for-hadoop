package com.esri.hadoop.hive;

import static org.junit.Assert.*;
import org.junit.Test;

import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredJavaObject;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredObject;
import org.apache.hadoop.hive.serde2.io.DoubleWritable;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.io.BytesWritable;

// select ST_AsText(ST_BinEnvelope(1.0, ST_Bin(1.0, ST_Point(0, 0)))) from onerow;
// select ST_AsText(ST_BinEnvelope(1.0, ST_Point(0.2, 0.3))) from onerow;

public class TestStBinEnvelope {

	private static final String UNIT_BIN_AT_ORIGIN =
		"POLYGON ((-0.5 -0.5, 0.5 -0.5, 0.5 0.5, -0.5 0.5, -0.5 -0.5))";

	// Points of the bin x -0.5..0.5, y -0.5..0.5 at bin size 1
	private static final double[][] POINTS_OF_UNIT_BIN = {
		{0, 0}, {0.2, 0.3}, {-0.4, 0.4}, {0.49, -0.49}, {0.2, 0.5}, {-0.5, 0.3}
	};

	@Test
	public void TestBinEnvelopeOfBinId() throws Exception {
		BytesWritable bwEnv = envelopeOfBinId(1.0, binId(1.0, point(0, 0)));
		assertEquals(UNIT_BIN_AT_ORIGIN, new ST_AsText().evaluate(bwEnv).toString());
	}

	@Test
	public void TestBinEnvelopeOfPointText() throws Exception {
		BytesWritable bwEnv = envelopeOfPoint(1.0, point(0.2, 0.3));
		assertEquals(UNIT_BIN_AT_ORIGIN, new ST_AsText().evaluate(bwEnv).toString());
	}

	@Test
	public void TestBinEnvelopeOfPointX() throws Exception {
		ST_MinX stMinX = new ST_MinX();
		ST_MaxX stMaxX = new ST_MaxX();
		for (double[] xy : POINTS_OF_UNIT_BIN) {
			BytesWritable bwEnv = envelopeOfPoint(1.0, point(xy[0], xy[1]));
			assertEquals(-0.5, stMinX.evaluate(bwEnv).get(), 0.0);
			assertEquals(0.5, stMaxX.evaluate(bwEnv).get(), 0.0);
		}
	}

	@Test
	public void TestBinEnvelopeOfPointY() throws Exception {
		ST_MinY stMinY = new ST_MinY();
		ST_MaxY stMaxY = new ST_MaxY();
		for (double[] xy : POINTS_OF_UNIT_BIN) {
			BytesWritable bwEnv = envelopeOfPoint(1.0, point(xy[0], xy[1]));
			assertEquals(-0.5, stMinY.evaluate(bwEnv).get(), 0.0);
			assertEquals(0.5, stMaxY.evaluate(bwEnv).get(), 0.0);
		}
	}

	@Test
	public void TestBinEnvelopeOfPointSameAsOfBinId() throws Exception {
		ST_AsText stAsText = new ST_AsText();
		double[] binSizes = {1.0, 0.5, 0.001, 250};
		double[][] points = {{0.2, 0.3}, {10.25, 20.75}, {-73.9857, 40.7484}, {-0.1, -0.1}, {1234.5, -987.25}};
		for (double binSize : binSizes) {
			for (double[] xy : points) {
				BytesWritable bwPt = point(xy[0], xy[1]);
				String ofBinId = stAsText.evaluate(envelopeOfBinId(binSize, binId(binSize, bwPt))).toString();
				String ofPoint = stAsText.evaluate(envelopeOfPoint(binSize, bwPt)).toString();
				assertEquals(ofBinId, ofPoint);
			}
		}
	}

	private static BytesWritable point(double x, double y) {
		return new ST_Point().evaluate(new DoubleWritable(x), new DoubleWritable(y));
	}

	private static Long binId(double binSize, BytesWritable bwPt) throws Exception {
		ST_Bin stBin = new ST_Bin();
		stBin.initialize(new ObjectInspector[] {
				PrimitiveObjectInspectorFactory.javaDoubleObjectInspector,
				PrimitiveObjectInspectorFactory.writableBinaryObjectInspector});
		return (Long)stBin.evaluate(new DeferredObject[] {
				new DeferredJavaObject(binSize), new DeferredJavaObject(bwPt)});
	}

	private static BytesWritable envelopeOfBinId(double binSize, Long binId) throws Exception {
		ST_BinEnvelope stBinEnv = new ST_BinEnvelope();
		stBinEnv.initialize(new ObjectInspector[] {
				PrimitiveObjectInspectorFactory.javaDoubleObjectInspector,
				PrimitiveObjectInspectorFactory.javaLongObjectInspector});
		return (BytesWritable)stBinEnv.evaluate(new DeferredObject[] {
				new DeferredJavaObject(binSize), new DeferredJavaObject(binId)});
	}

	private static BytesWritable envelopeOfPoint(double binSize, BytesWritable bwPt) throws Exception {
		ST_BinEnvelope stBinEnv = new ST_BinEnvelope();
		stBinEnv.initialize(new ObjectInspector[] {
				PrimitiveObjectInspectorFactory.javaDoubleObjectInspector,
				PrimitiveObjectInspectorFactory.writableBinaryObjectInspector});
		return (BytesWritable)stBinEnv.evaluate(new DeferredObject[] {
				new DeferredJavaObject(binSize), new DeferredJavaObject(bwPt)});
	}

}
