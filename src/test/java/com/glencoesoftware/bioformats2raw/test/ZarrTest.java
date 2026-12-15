/**
 * Copyright (c) 2019 Glencoe Software, Inc. All rights reserved.
 *
 * This software is distributed under the terms described by the LICENSE.txt
 * file you can find at the root of the distribution bundle.  If the file is
 * missing please request a copy by contacting info@glencoesoftware.com
 */
package com.glencoesoftware.bioformats2raw.test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.scalableminds.bloscjava.Blosc;
import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.core.Attributes;
import dev.zarr.zarrjava.core.chunkkeyencoding.Separator;
import dev.zarr.zarrjava.store.FilesystemStore;
import dev.zarr.zarrjava.utils.Utils;
import dev.zarr.zarrjava.v2.Array;
import dev.zarr.zarrjava.v2.DataType;
import dev.zarr.zarrjava.v2.Endianness;
import dev.zarr.zarrjava.v2.Group;
import dev.zarr.zarrjava.v2.codec.Codec;
import dev.zarr.zarrjava.v2.codec.core.BloscCodec;
import dev.zarr.zarrjava.v2.codec.core.ZlibCodec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.glencoesoftware.bioformats2raw.Converter;
import com.glencoesoftware.bioformats2raw.Downsampling;
import loci.common.services.ServiceFactory;
import loci.formats.FormatTools;
import loci.formats.Memoizer;
import loci.formats.ome.OMEXMLMetadata;
import loci.formats.services.OMEXMLService;
import ome.xml.model.OME;
import ome.xml.model.Pixels;
import picocli.CommandLine;
import picocli.CommandLine.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.opencv.core.Core;

public class ZarrTest extends AbstractZarrTest {

  @Override
  String getNGFFVersion() {
    return "0.4";
  }

  @Override
  void checkPlateDimensions(Map<String, Object> plate,
    int rowCount, int colCount, int fieldCount)
  {
    checkPlateDimensions(plate, rowCount, colCount, fieldCount, true);
  }

  @Override
  void checkMultiscale(Map<String, Object> multiscale, String name) {
    assertEquals(getNGFFVersion(), multiscale.get("version"));
    assertEquals(name, multiscale.get("name"));
  }

  /**
   * Test a fake file with default values smaller than
   * the default tile size (512 vs 1024).
   */
  @Test
  public void testDefaultIsTooBig() throws Exception {
    input = fake();
    assertTool();
  }

  /**
   * Test additional format string args.
   */
  @Test
  public void testAdditionalScaleFormatStringArgs() throws Exception {
    input = fake("series", "2");
    Path csv = Files.createTempFile(null, ".csv");
    Files.write(csv, Arrays.asList((new String[] {
      "abc,888,def",
      "ghi,999,jkl"
    })));
    csv.toFile().deleteOnExit();
    assertTool(
        "--scale-format-string", "%3$s/%4$s/%1$s/%2$s",
        "--additional-scale-format-string-args", csv.toString()
    );
    Group series0 = Group.open(store.resolve("abc/888/0"));
    Array.open(store.resolve("abc/888/0/0"));
    series0 = Group.open(store.resolve("ghi/999/1"));
    Array.open(store.resolve("ghi/999/1/0"));

    Group z = Group.open(store.resolve("OME"));
    String[] groupMap =
      z.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 2);
    assertEquals(groupMap[0], "abc/888/0");
    assertEquals(groupMap[1], "ghi/999/1");
  }

  /**
   * Test single directory scale format string.
   *
   * @param format scale format string
   */
  @ParameterizedTest
  @ValueSource(strings = {"%2$d", "%2$d/"})
  public void testSingleDirectoryScaleFormat(String format) throws Exception {
    input = fake();
    assertTool("--scale-format-string", format);
    Group series0 = Group.open(store.resolve());
    Array.open(store.resolve("0"));
    List<Map<String, Object>> multiscales = getMultiscales("");
    assertEquals(1, multiscales.size());

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    for (int i=0; i<datasets.size(); i++) {
      assertEquals(String.valueOf(i), datasets.get(i).get("path"));
    }
  }

  /**
   * Test a fake file conversion and ensure the layout is set and that the
   * output is nested.
   */
  @Test
  public void testDefaultLayoutIsSetAndIsNested() throws Exception {
    input = fake();
    assertTool();
    Group z = Group.open(store.resolve());
    Integer layout =
        z.metadata().attributes().getInt("bioformats2raw.layout");

    Group omeGroup = Group.open(store.resolve("OME"));
    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 1);
    assertEquals(groupMap[0], "0");

    Array series0 = Array.open(store.resolve("0", "0"));

    // check that the correct separator was used
    assertEquals(series0.metadata().dimensionSeparator, Separator.SLASH);

    // Also ensure we're using the latest .zarray metadata
    ObjectMapper objectMapper = new ObjectMapper();
    JsonNode root = objectMapper.readTree(
        output.resolve("0/0/.zarray").toFile());
    assertEquals("/", root.path("dimension_separator").asText());
    assertEquals(Converter.LAYOUT, layout);

    // make sure pixel data was actually written
    // TODO
    /*
    FileSystemStore store =
      new FileSystemStore(output.resolve("0").resolve("0"));
    assertEquals(store.getKeysEndingWith("").size(), 7);
    */
  }

  /**
   * Test that multiscales metadata is present.
   */
  @Test
  public void testMultiscalesMetadata() throws Exception {
    input = fake();
    assertTool();
    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    assertEquals("0", datasets.get(0).get("path"));

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TCZYX", null);

    for (int r=0; r<datasets.size(); r++) {
      Map<String, Object> dataset = datasets.get(r);
      List<Map<String, Object>> transforms =
        (List<Map<String, Object>>) dataset.get("coordinateTransformations");
      assertEquals(1, transforms.size());
      Map<String, Object> scale = transforms.get(0);
      assertEquals("scale", scale.get("type"));
      List<Double> axisValues = (List<Double>) scale.get("scale");

      assertEquals(5, axisValues.size());
      double factor = Math.pow(2, r);
      // X and Y are the only dimensions that are downsampled,
      // so the TCZ physical scales remain the same across all resolutions
      assertEquals(axisValues, Arrays.asList(new Double[] {
        1.0, 1.0, 1.0, factor, factor}));
    }
  }

  /**
   * Test alternative dimension order.
   */
  @Test
  public void testXYCZTDimensionOrder() throws Exception {
    input = fake("sizeC", "2", "dimOrder", "XYCZT");
    assertTool();
    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 2, 1, 512, 512}, array.metadata().shape);
  }

  /**
   * Test using a forced dimension order.
   */
  @Test
  public void testSetXYCZTDimensionOrder() throws Exception {
    input = fake("sizeC", "2");
    assertTool("--dimension-order", "XYCZT");
    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 2, 512, 512}, array.metadata().shape);

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TZCYX", null);
  }

  /**
   * Test setting original (source file) dimension order.
   */
  @Test
  public void testSetOriginalDimensionOrder() throws Exception {
    input = fake("sizeC", "2", "dimOrder", "XYCZT");
    assertTool("--dimension-order", "original");
    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 2, 512, 512}, array.metadata().shape);

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TZCYX", null);
  }

  /**
   * Test that physical sizes are saved in axes/transformations metadata.
   */
  @Test
  public void testPhysicalSizes() throws Exception {
    input = fake("physicalSizeX", "1.0Å",
      "physicalSizeY", "0.5mm",
      "physicalSizeZ", "2cm");
    assertTool();

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TCZYX",
      new String[] {null, null, "centimeter", "millimeter", "angstrom"});

    List<Map<String, Object>> datasets =
      (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(2, datasets.size());

    for (int r=0; r<datasets.size(); r++) {
      Map<String, Object> dataset = datasets.get(r);
      List<Map<String, Object>> transforms =
        (List<Map<String, Object>>) dataset.get("coordinateTransformations");
      assertEquals(1, transforms.size());
      Map<String, Object> scale = transforms.get(0);
      assertEquals("scale", scale.get("type"));
      List<Double> axisValues = (List<Double>) scale.get("scale");

      assertEquals(5, axisValues.size());
      double factor = Math.pow(2, r);
      // X and Y are the only dimensions that are downsampled,
      // so the TCZ physical scales remain the same across all resolutions
      assertEquals(axisValues, Arrays.asList(new Double[] {
        1.0, 1.0, 2.0, 0.5 * factor, factor}));
    }
  }

  /**
   * Test that physical sizes with invalid units are not saved in
   * axes metadata.
   */
  @Test
  public void testInvalidUnitPhysicalSizes() throws Exception {
    input = fake("physicalSizeX", "1pixel",
      "physicalSizeY", "0.5thou",
      "physicalSizeZ", "2dam");
    assertTool();

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TCZYX",
      new String[] {null, null, null, null, null});

    List<Map<String, Object>> datasets =
      (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(2, datasets.size());

    for (int r=0; r<datasets.size(); r++) {
      Map<String, Object> dataset = datasets.get(r);
      List<Map<String, Object>> transforms =
        (List<Map<String, Object>>) dataset.get("coordinateTransformations");
      assertEquals(1, transforms.size());
      Map<String, Object> scale = transforms.get(0);
      assertEquals("scale", scale.get("type"));
      List<Double> axisValues = (List<Double>) scale.get("scale");

      assertEquals(5, axisValues.size());
      double factor = Math.pow(2, r);
      // X and Y are the only dimensions that are downsampled,
      // so the TCZ physical scales remain the same across all resolutions
      assertEquals(axisValues, Arrays.asList(new Double[] {
        1.0, 1.0, 2.0, 0.5 * factor, factor}));
    }

    // Check dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512},
      series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 1, 1, 1, shape, series0);
  }

  /**
   * Test using a different tile size from the default (1024).
   */
  @Test
  public void testSetSmallerDefault() throws Exception {
    input = fake();
    assertTool("-h", "128", "-w", "128");
    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, array.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 128, 128},
      array.metadata().chunkShape());
  }

  /**
   * Test using a different tile size from the default (1024) the does not
   * divide evenly.
   */
  @Test
  public void testSetSmallerDefaultWithRemainder() throws Exception {
    input = fake();
    assertTool("-h", "384", "-w", "384");
    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, array.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 384, 384}, array.metadata().chunkShape());
  }

  /**
   * Test more than one series.
   */
  @Test
  public void testMultiSeries() throws Exception {
    input = fake("series", "2");
    assertTool();
    Group omeGroup = Group.open(store.resolve("OME"));

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 2);
    assertEquals(groupMap[0], "0");
    assertEquals(groupMap[1], "1");

    // Check series 0 dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 1, 1, 1, shape, series0);

    // Check series 1 dimensions and special pixels
    Array series1 = Array.open(store.resolve("1", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series1.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series1.metadata().chunkShape());
    checkSpecialPixels(1, 1, 1, 1, shape, series1);

    OME ome = getOMEMetadata();
    assertEquals(2, ome.sizeOfImageList());
    for (int i=0; i<ome.sizeOfImageList(); i++) {
      assertNotNull(ome.getImage(i).getPixels().getMetadataOnly());
    }
  }

  /**
   * Test single beginning -series conversion.
   */
  @Test
  public void testSingleBeginningSeries() throws Exception {
    input = fake("series", "2");
    assertTool("-s", "0");
    Group omeGroup = Group.open(store.resolve("OME"));

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 1);
    assertEquals(groupMap[0], "0");

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscales.get(0), "image");
    assertEquals(ome.getImage(0).getName(), multiscales.get(0).get("name"));

    // Check series 0 dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 1, 1, 1, shape, series0);
    try {
      Array.open(store.resolve("1", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
  }

  /**
   * Test single end series conversion.
   */
  @Test
  public void testSingleEndSeries() throws Exception {
    input = fake("series", "2");
    assertTool("-s", "1");
    Group omeGroup = Group.open(store.resolve("OME"));

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 1);
    assertEquals(groupMap[0], "0");

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscales.get(0), "image 2");
    assertEquals(ome.getImage(0).getName(), multiscales.get(0).get("name"));

    // Check series 1 dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(1, 1, 1, 1, shape, series0);
    try {
      Array.open(store.resolve("1", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
  }

  /**
   * Test single middle series conversion.
   */
  @Test
  public void testSingleMiddleSeries() throws Exception {
    input = fake("series", "3", "sizeZ", "10");
    assertTool("-s", "1");
    Group omeGroup = Group.open(store.resolve("OME"));

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 1);
    assertEquals(groupMap[0], "0");

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscales.get(0), "image 2");
    assertEquals(ome.getImage(0).getName(), multiscales.get(0).get("name"));

    // Check series 1 dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(
      new long[] {1, 1, 10, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(1, 1, 1, 1, shape, series0);
    try {
      Array.open(store.resolve("1", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
    try {
      Array.open(store.resolve("2", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
  }

  /**
   * Test last two series conversion.
   */
  @Test
  public void testTwoLastSeries() throws Exception {
    input = fake("series", "3", "sizeZ", "10");
    assertTool("-s", "1,2");
    Group omeGroup = Group.open(store.resolve("OME"));

    int seriesCount = 2;

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, seriesCount);

    OME ome = getOMEMetadata();
    assertEquals(seriesCount, ome.sizeOfImageList());

    for (int i=0; i<seriesCount; i++) {
      assertEquals(groupMap[i], String.valueOf(i));

      List<Map<String, Object>> multiscales = getMultiscales(String.valueOf(i));
      assertEquals(1, multiscales.size());

      Map<String, Object> multiscale = multiscales.get(0);
      checkMultiscale(multiscale, "image " + (i + 2));
      assertEquals(ome.getImage(i).getName(), multiscale.get("name"));

      // Check series dimensions and special pixels
      Array series = Array.open(store.resolve(String.valueOf(i), "0"));
      assertArrayEquals(
        new long[] {1, 1, 10, 512, 512}, series.metadata().shape);
      assertArrayEquals(
        new int[] {1, 1, 1, 512, 512}, series.metadata().chunkShape());
      int[] shape = new int[] {1, 1, 1, 512, 512};
      checkSpecialPixels(i + 1, 1, 1, 1, shape, series);
    }
    try {
      Array.open(store.resolve("2", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
  }

  /**
   * Test more than one Z-section.
   */
  @Test
  public void testMultiZ() throws Exception {
    input = fake("sizeZ", "2");
    assertTool();

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 2, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());

    // Check Z 0 special pixels
    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 2, 1, 1, shape, series0);
  }

  /**
   * Test more than one channel.
   */
  @Test
  public void testMultiC() throws Exception {
    input = fake("sizeC", "2");
    assertTool();

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 2, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());

    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 1, 2, 1, shape, series0);
  }

  /**
   * Test more than one timepoint.
   */
  @Test
  public void testMultiT() throws Exception {
    input = fake("sizeT", "2");
    assertTool();

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {2, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());

    int[] shape = new int[] {1, 1, 1, 512, 512};
    checkSpecialPixels(0, 1, 1, 2, shape, series0);
  }

  /**
   * Test compact representation of multiple Z sections
   * with a single channel and timepoint.
   * The result should be a 3D array, not a 5D array.
   */
  @Test
  public void testCompactDimensions() throws Exception {
    input = fake("sizeZ", "3");
    assertTool("--compact");
    Group group = Group.open(store.resolve());

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {3, 512, 512}, series0.metadata().shape);
    assertArrayEquals(new int[] {1, 512, 512}, series0.metadata().chunkShape());

    // Check special pixels for each plane
    int[] shape = new int[] {1, 512, 512};
    checkSpecialPixels(0, 3, 0, 0, shape, series0);

    // check that 3 axes were written instead of 5
    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    assertEquals("0", datasets.get(0).get("path"));

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "ZYX", null);
  }

  /**
   * Test compact representation of single XY plane.
   */
  @Test
  public void testCompactXY() throws Exception {
    input = fake();
    assertTool("--compact");
    Group group = Group.open(store.resolve());

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {512, 512}, series0.metadata().shape);
    assertArrayEquals(new int[] {512, 512}, series0.metadata().chunkShape());

    // Check special pixels for each plane
    int[] shape = new int[] {512, 512};
    checkSpecialPixels(0, 0, 0, 0, shape, series0);

    // check that 2 axes were written instead of 5
    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    assertEquals("0", datasets.get(0).get("path"));

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "YX", null);
  }

  /**
   * Test compact representation of dataset with Y=1.
   */
  @Test
  public void testCompactSingleY() throws Exception {
    input = fake("sizeY", "1", "sizeZ", "300");
    assertTool("--compact");
    Group group = Group.open(store.resolve());

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {300, 512}, series0.metadata().shape);
    assertArrayEquals(new int[] {1, 512}, series0.metadata().chunkShape());

    // Check special pixels for each plane
    int[] shape = new int[] {1, 512};
    checkSpecialPixels(0, 300, 0, 0, shape, series0);

    // check that 2 axes were written instead of 5
    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    assertEquals("0", datasets.get(0).get("path"));

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "ZX", null);
  }

  /**
   * Test compact representation of XT data.
   * This should throw an exception as there is only one
   * spatial dimension greater than 1.
   */
  @Test
  public void testCompactInvalid2D() throws Exception {
    input = fake("sizeY", "1", "sizeT", "4");
    assertThrows(ExecutionException.class, () -> {
      assertTool("--compact");
    });
  }

  /**
   * Test compact representation of single pixel.
   * This should throw an exception.
   */
  @Test
  public void testCompactSinglePixel() throws Exception {
    input = fake("sizeX", "1", "sizeY", "1");
    assertThrows(ExecutionException.class, () -> {
      assertTool("--compact");
    });
  }

  /**
   * Test compact representation of multiple channels and
   * timepoints with a single Z section.
   * The result should be a 4D array, not a 5D array.
   */
  @Test
  public void testCompact4D() throws Exception {
    input = fake("sizeC", "4", "sizeT", "2");
    assertTool("--compact");
    Group group = Group.open(store.resolve());

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {2, 4, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 512, 512}, series0.metadata().chunkShape());

    // Check special pixels for each plane
    int[] shape = new int[] {1, 1, 512, 512};
    checkSpecialPixels(0, 0, 4, 2, shape, series0);

    // check that 3 axes were written instead of 5
    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
            (List<Map<String, Object>>) multiscale.get("datasets");
    assertTrue(datasets.size() > 0);
    assertEquals("0", datasets.get(0).get("path"));

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TCYX", null);
  }

  /**
   * Test the progress listener API.
   */
  @Test
  public void testProgressListener() throws Exception {
    input = fake("sizeX", "8192", "sizeY", "8192", "sizeZ", "5");

    Converter progressConverter = new Converter();
    TestProgressListener listener = new TestProgressListener();
    progressConverter.setProgressListener(listener);

    try {
      CommandLine.call(progressConverter,
        new String[] {input.toString(), output.toString()});
    }
    catch (RuntimeException rt) {
      throw rt;
    }
    catch (Throwable t) {
      throw new RuntimeException(t);
    }

    Integer[] expectedChunkCounts = new Integer[] {320, 80, 20, 5, 5, 5};
    Integer[] chunkCounts = listener.getChunkCounts();
    assertArrayEquals(expectedChunkCounts, chunkCounts);
    long totalChunkCount = 0;
    for (Integer t : expectedChunkCounts) {
      totalChunkCount += t;
    }
    assertEquals(totalChunkCount, listener.getTotalChunkCount());
    assertEquals(totalChunkCount, listener.getSeriesChunkCount());
  }

  /**
   * Test pixel type preservation.
   *
   * @param type string representation of Bio-Formats pixel type
   * @param dataType expected corresponding Zarr data type
   */
  @ParameterizedTest
  @MethodSource("getPixelTypes")
  public void testPixelType(String type, DataType dataType) throws Exception {
    input = fake("pixelType", type);
    assertTool();
    Group z = Group.open(store.resolve());

    // Check series dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    assertEquals(dataType, series0.metadata().dataType);
    assertEquals(Endianness.LITTLE, series0.metadata().endianness);
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    int[] shape = new int[] {1, 1, 1, 512, 512};

    int pixelType = FormatTools.pixelTypeFromString(type);
    checkSpecialPixels(0, 1, 1, 1, shape, series0, pixelType);

    OME ome = getOMEMetadata();
    assertFalse(ome.getImage(0).getPixels().getBigEndian());
  }

  /**
   * @return pairs of pixel type strings and Zarr data types
   */
  static Stream<Arguments> getPixelTypes() {
    return Stream.of(
      Arguments.of("float", DataType.FLOAT32),
      Arguments.of("double", DataType.FLOAT64),
      Arguments.of("uint32", DataType.UINT32),
      Arguments.of("int32", DataType.INT32)
    );
  }

  /**
   * @return an array of dimensions ordered XYZCT
   * and the dimensionOrder to be used
   */
  static Stream<Arguments> getDimensions() {
    return Stream.of(
      Arguments.of(new int[]{512, 512, 64, 1, 1}, "XYZCT"),
      Arguments.of(new int[]{512, 512, 32, 3, 100}, "XYZCT"),
      Arguments.of(new int[]{512, 512, 16, 1, 1}, "XYCTZ"),
      Arguments.of(new int[]{512, 512, 32, 3, 100}, "XYCTZ")
    );
  }

  /**
   * @return compression settings
   */
  static Stream<Arguments> getCompressionSettings() {
    return Stream.of(
      Arguments.of((Object) new String[] {"-c", "zlib"}),
      Arguments.of((Object) new String[] {"-c", "zlib",
        "--compression-properties", "level=1"}),
      Arguments.of((Object) new String[] {"-c", "blosc",
        "--compression-properties", "cname=zlib",
        "--compression-properties", "blocksize=8"}),
      Arguments.of((Object) new String[] {"-c", "blosc",
        "--compression-properties", "clevel=1",
        "--compression-properties", "shuffle=noshuffle"})
    );
  }

  /**
   * @return compression settings expected to throw an exception
   */
  static Stream<Arguments> getBadCompressionSettings() {
    return Stream.of(
      Arguments.of("gzip"),
      Arguments.of("zstd")
    );
  }

  /**
   * Test different compression options.
   *
   * @param options compression type and properties passed directly to converter
   */
  @ParameterizedTest
  @MethodSource("getCompressionSettings")
  public void testCompressionOptions(String[] options) throws Exception {
    input = fake();
    assertTool(options);

    Array array = Array.open(store.resolve("0", "0"));
    Codec codec = array.metadata().compressor;
    if (options[1].equals("zlib")) {
      assertEquals(codec.getClass(), ZlibCodec.class);
      if (options.length == 4) {
        ZlibCodec c = (ZlibCodec) codec;
        String[] option = options[3].split("=");
        assertEquals(option[0], "level");
        assertEquals(Integer.parseInt(option[1]), c.level);
      }
    }
    else if (options[1].equals("blosc")) {
      assertEquals(codec.getClass(), BloscCodec.class);
      if (options.length > 3) {
        BloscCodec c = (BloscCodec) codec;
        for (int i=2; i<options.length; i+=2) {
          assertEquals(options[i], "--compression-properties");
          String[] option = options[i + 1].split("=");
          if (option[0].equals("clevel")) {
            assertEquals(Integer.parseInt(option[1]), c.clevel);
          }
          else if (option[0].equals("cname")) {
            assertEquals(option[1], c.cname.getValue());
          }
          else if (option[0].equals("blocksize")) {
            assertEquals(Integer.parseInt(option[1]), c.blocksize);
          }
          else if (option[0].equals("shuffle")) {
            assertEquals(Blosc.Shuffle.fromString(option[1]), c.shuffle);
          }
        }
      }
    }
    else {
      fail("Unexpected compression type " + options[1]);
    }
  }

  /**
   * Test different invalid compression options.
   *
   * @param codec codec name
   */
  @ParameterizedTest
  @MethodSource("getBadCompressionSettings")
  public void testBadCompressionOptions(String codec) throws IOException {
    input = fake();
    assertThrows(ExecutionException.class, () -> {
      assertTool("-c", codec);
    });
  }

  /**
   * Test that there are no edge effects when tiles do not divide evenly
   * and downsampling.
   */
  @Test
  public void testDownsampleEdgeEffectsUInt8() throws Exception {
    input = fake("sizeX", "60", "sizeY", "300");
    assertTool("-w", "25", "-h", "75");
    Group z = Group.open(store.resolve());

    // Check series dimensions
    Array series1 = Array.open(store.resolve("0", "1"));
    assertArrayEquals(new long[] {1, 1, 1, 150, 30}, series1.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 75, 25}, series1.metadata().chunkShape());
    long[] shape = new long[] {1, 1, 1, 75, 5};
    long[] offset = new long[] {0, 0, 0, 75, 25};
    ucar.ma2.Array tile = series1.read(offset, shape);
    // Last row first pixel should be the 2x2 downsampled value;
    // test will break if the downsampling algorithm changes
    assertEquals(50, tile.getByte(75 * 4));
  }

  /**
   * Test that there are no edge effects when tiles do not divide evenly
   * and downsampling.
   */
  @Test
  public void testDownsampleEdgeEffectsUInt16() throws Exception {
    input = fake("sizeX", "60", "sizeY", "300", "pixelType", "uint16");
    assertTool("-w", "25", "-h", "75");
    Group z = Group.open(store.resolve());

    Array series0 = Array.open(store.resolve("0", "0"));
    assertEquals(DataType.UINT16, series0.metadata().dataType);
    assertArrayEquals(new long[] {1, 1, 1, 300, 60}, series0.metadata().shape);
    long[] shape = new long[] {1, 1, 1, 10, 10};
    long[] offset = new long[] {0, 0, 0, 290, 0};
    ucar.ma2.Array tile = series0.read(offset, shape);
    for (int y=0; y<10; y++) {
      for (int x=0; x<10; x++) {
        assertEquals(x, tile.getShort(y * 10 + x));
      }
    }

    // Check series dimensions
    Array series1 = Array.open(store.resolve("0", "1"));
    assertEquals(DataType.UINT16, series1.metadata().dataType);
    assertArrayEquals(new long[] {1, 1, 1, 150, 30}, series1.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 75, 25}, series1.metadata().chunkShape());
    shape = new long[] {1, 1, 1, 75, 5};
    offset = new long[] {0, 0, 0, 75, 25};
    tile = series1.read(offset, shape);
    // Last row first pixel should be the 2x2 downsampled value;
    // test will break if the downsampling algorithm changes
    assertEquals(50, tile.getShort(75 * 4));
  }

  /**
   * Test that original metadata is saved.
   */
  @Test
  public void testOriginalMetadata() throws Exception {
    Map<String, String> originalMetadata = new HashMap<String, String>();
    originalMetadata.put("key1", "value1");
    originalMetadata.put("key2", "value2");

    input = fake(null, null, originalMetadata);
    assertTool();
    Path omexml = output.resolve("OME").resolve("METADATA.ome.xml");
    StringBuilder xml = new StringBuilder();
    Files.lines(omexml).forEach(v -> xml.append(v));

    OMEXMLService service =
      new ServiceFactory().getInstance(OMEXMLService.class);
    OMEXMLMetadata retrieve =
      (OMEXMLMetadata) service.createOMEXMLMetadata(xml.toString());
    Hashtable convertedMetadata = service.getOriginalMetadata(retrieve);
    assertEquals(originalMetadata.size(), convertedMetadata.size());
    for (String key : originalMetadata.keySet()) {
      assertEquals(originalMetadata.get(key), convertedMetadata.get(key));
    }
  }

  /**
   * Test that execution fails if the output directory already exists and the
   * <code>--overwrite</code> option has not been supplied.
   */
  @Test
  public void testFailIfNoOverwrite() throws IOException {
    input = fake();
    Files.createDirectory(output);
    assertThrows(ExecutionException.class, () -> {
      assertTool();
    });
  }

  /**
   * Test that execution succeeds if the output directory already exists and
   * the <code>--overwrite</code> option has been supplied.
   */
  @Test
  public void testOverwrite() throws IOException {
    input = fake();
    Files.createDirectory(output);
    assertTool("--overwrite");
  }

  /**
   * Test that appropriate metadata is written for each downsampling type.
   *
   * @param type downsampling type
   */
  @ParameterizedTest
  @EnumSource(Downsampling.class)
  public void testDownsampleTypes(Downsampling type)
    throws IOException, ZarrException
  {
    input = fake();
    assertTool("--downsample-type", type.toString());

    List<Map<String, Object>> multiscales = getMultiscales("0");
    assertEquals(1, multiscales.size());
    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");

    Map<String, String> metadata =
      (Map<String, String>) multiscale.get("metadata");
    assertNotNull(metadata);

    String version = metadata.get("version");
    String method = metadata.get("method");
    assertNotNull(version);
    assertNotNull(method);

    if (type != Downsampling.SIMPLE) {
      assertEquals(type.getName(), multiscale.get("type"));
      assertEquals(Core.VERSION, version);
      assertEquals("org.opencv.imgproc.Imgproc." +
        (type == Downsampling.GAUSSIAN ? "pyrDown" : "resize"), method);
    }
    else {
      assertEquals("Bio-Formats " + FormatTools.VERSION, version);
      assertEquals("loci.common.image.SimpleImageScaler", method);
    }
  }

  /**
   * Make sure an informative exception is thrown when trying to use
   * OpenCV to downsample int8 data.
   * See https://github.com/opencv/opencv/issues/7862
   */
  @Test
  public void testUnsupportedOpenCVType() throws Exception {
    input = fake("pixelType", "int8");
    assertThrows(ExecutionException.class, () -> {
      assertTool("--downsample-type", "LINEAR");
    });
  }

  /**
   * Make sure an informative exception is thrown when trying to use
   * OpenCV to downsample int32 data. Uses the API instead of
   * command line arguments.
   * See https://github.com/opencv/opencv/issues/7862
   */
  @Test
  public void testUnsupportedOpenCVTypeAPI() throws Exception {
    input = fake("pixelType", "int32");
    Converter apiConverter = new Converter();
    CommandLine cmd = new CommandLine(apiConverter);
    cmd.parseArgs(); // this sets default values for all options

    apiConverter.setInputPath(input.toString());
    apiConverter.setOutputPath(output.toString());
    apiConverter.setDownsampling(Downsampling.AREA);

    assertThrows(UnsupportedOperationException.class, () -> {
      apiConverter.call();
    });
  }

  /**
   * Test that nested storage works equivalently.
   *
   * @param nested whether to use "/" or "." as the chunk separator.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testNestedStorage(boolean nested) throws IOException {
    input = fake();
    assertTool(nested ? "--nested" : "--no-nested");
    if (nested) {
      assertTrue(output.resolve("0/0/0/0/0/0/0").toFile().exists());
    }
    else {
      assertTrue(output.resolve("0/0/0.0.0.0.0").toFile().exists());
    }
  }

  /**
   * Convert a plate with the --no-hcs option.
   * The output should not be compliant with OME Zarr HCS.
   */
  @Test
  public void testNoHCSOption() throws Exception {
    input = fake(
      "plates", "1", "plateAcqs", "1",
      "plateRows", "2", "plateCols", "3", "fields", "2");
    assertTool("--no-hcs");

    Group z = Group.open(store.resolve());
    Group omeGroup = Group.open(store.resolve("OME"));

    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 12);
    for (int i=0; i<12; i++) {
      assertEquals(groupMap[i], String.valueOf(i));
    }

    // Check dimensions and block size
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 512, 512}, series0.metadata().chunkShape());
    // 12 series + OME group + .zgroup + .zattrs
    assertEquals(15, store.listChildren().count());

    // Check OME metadata
    OME ome = getOMEMetadata();
    assertEquals(0, ome.sizeOfPlateList());
  }

  /**
   * Make sure conversion fails when multiple plates are present.
   */
  @Test
  public void testMultiPlates() throws Exception {
    input = fake(
      "plates", "2", "plateAcqs", "1",
      "plateRows", "2", "plateCols", "3", "fields", "2");
    assertThrows(ExecutionException.class, () -> {
      assertTool();
    });
  }

  /**
   * Convert a plate with default options.
   * The output should be compliant with OME Zarr HCS.
   */
  @Test
  public void testHCSMetadata() throws Exception {
    input = fake(
      "plates", "1", "plateAcqs", "1",
      "plateRows", "2", "plateCols", "3", "fields", "2");
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 2;
    int colCount = 3;
    int fieldCount = 2;

    Group omeGroup = Group.open(store.resolve("OME"));
    List<String> groupMap =
      (List<String>) omeGroup.metadata().attributes().get("series");
    checkPlateSeriesMetadata(groupMap, rowCount, colCount, fieldCount);

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("A", Arrays.asList("1", "2", "3"));
    plateMap.put("B", Arrays.asList("1", "2", "3"));
    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 512, 512);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    checkPlateDimensions(plate, rowCount, colCount, fieldCount);

    // TODO: better use of Attributes?

    // check well metadata
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    for (Map<String, Object> row : rows) {
      String rowName = (String) row.get("name");
      for (Map<String, Object> column : columns) {
        String columnName = (String) column.get("name");
        Group wellGroup = Group.open(store.resolve(rowName, columnName));
        Map<Integer, Integer> wellAcquisitions =
            new HashMap<Integer, Integer>();
        wellAcquisitions.put(0, 0);
        wellAcquisitions.put(1, 0);
        checkWell(wellGroup, fieldCount, wellAcquisitions);
      }
    }

    // check OME metadata
    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfPlateList());
  }

  /**
   * Convert a subset of a plate.
   * The output should be compliant with OME Zarr HCS.
   */
  @Test
  public void testHCSSubset() throws Exception {
    input = fake(
      "plates", "1", "plateAcqs", "1",
      "plateRows", "8", "plateCols", "12", "fields", "3");
    // pick 2 non-adjacent wells, A2 and C4
    assertTool("--series", "3,4,5,81,82,83");

    Group z = Group.open(store.resolve());

    String[] wellPaths = new String[] {"A/2/", "C/4/"};
    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 3;

    Group omeGroup = Group.open(store.resolve("OME"));
    List<String> groupMap =
      (List<String>) omeGroup.metadata().attributes().get("series");
    assertEquals(groupMap.size(), 6);

    int index = 0;
    for (String wellPath : wellPaths) {
      for (int f=0; f<fieldCount; f++) {
        assertEquals(groupMap.get(index++), wellPath + f);
      }
    }

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("A", Arrays.asList("2"));
    plateMap.put("C", Arrays.asList("4"));
    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 512, 512);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");

    assertEquals(fieldCount, ((Number) plate.get("field_count")).intValue());
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> acquisitions =
      (List<Map<String, Object>>) plate.get("acquisitions");
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertEquals(1, acquisitions.size());
    assertEquals(0, acquisitions.get(0).get("id"));

    // make sure the original plate dimensions are captured
    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    // but only the selected number of wells have data
    assertEquals(2, wells.size());
    assertEquals("A/2", wells.get(0).get("path"));
    assertEquals("C/4", wells.get(1).get("path"));

    // check well metadata

    Map<Integer, Integer> wellAcquisitions =
        new HashMap<Integer, Integer>();
    for (int f=0; f<fieldCount; f++) {
      wellAcquisitions.put(f, 0);
    }

    Group a2 = Group.open(store.resolve("A", "2"));
    checkWell(a2, fieldCount, wellAcquisitions);
    Group c4 = Group.open(store.resolve("C", "4"));
    checkWell(c4, fieldCount, wellAcquisitions);

    // check OME metadata
    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfPlateList());
    assertEquals(6, ome.sizeOfImageList());
  }

  /**
   * Check for OMERO rendering metadata.
   */
  @Test
  public void testOMERO() throws Exception {
    input = getTestFile("colors.ome.xml");
    assertTool();

    String[][] names = {{"orange"}, {"green", "blue"}, {"blue"}};
    String[][] colors = {{"FF7F00"}, {"00FF00", "0000FF"}, {"808080"}};

    for (int i=0; i<names.length; i++) {
      Group z = Group.open(store.resolve(String.valueOf(i)));
      Attributes omero = z.metadata().attributes().getAttributes("omero");

      Map<String, Object> rdefs = (Map<String, Object>) omero.get("rdefs");
      assertEquals(
        names[i].length == 1 ? "greyscale" : "color", rdefs.get("model"));

      List<Map<String, Object>> channels =
            (List<Map<String, Object>>) omero.get("channels");
      assertEquals(names[i].length, channels.size());

      for (int c=0; c<names[i].length; c++) {
        Map<String, Object> channel = channels.get(c);
        assertEquals(names[i][c], channel.get("label"));
        assertEquals(colors[i][c], channel.get("color"));
        assertEquals(true, channel.get("active"));
      }
    }
  }

  /**
   * Check for OMERO rendering metadata on a 4 channel image.
   */
  @Test
  public void testOMEROMultiC() throws Exception {
    input = getTestFile("multichannel-colors.ome.xml");
    assertTool();

    String[] names = {"orange", "green", "blue", "red"};
    String[] colors = {"FF7F00", "00FF00", "0000FF", "FF0000"};

    Group z = Group.open(store.resolve("0"));
    Attributes omero = z.metadata().attributes().getAttributes("omero");

    Map<String, Object> rdefs = (Map<String, Object>) omero.get("rdefs");
    assertEquals("color", rdefs.get("model"));

    List<Map<String, Object>> channels =
          (List<Map<String, Object>>) omero.get("channels");
    assertEquals(names.length, channels.size());

    for (int c=0; c<channels.size(); c++) {
      Map<String, Object> channel = channels.get(c);
      assertEquals(names[c], channel.get("label"));
      assertEquals(colors[c], channel.get("color"));
      assertEquals(c < 3, channel.get("active"));
    }
  }

  /**
   * Check for OMERO rendering metadata on a 3 channel image with
   * no channel names.
   */
  @Test
  public void testOMEROChannelNames() throws Exception {
    input = getTestFile("multichannel-no-names.ome.xml");
    assertTool();

    String[] names = {"300.0", "600.0", "350.0"};

    Group z = Group.open(store.resolve("0"));
    Attributes omero = z.metadata().attributes().getAttributes("omero");

    Map<String, Object> rdefs = (Map<String, Object>) omero.get("rdefs");

    List<Map<String, Object>> channels =
          (List<Map<String, Object>>) omero.get("channels");
    assertEquals(names.length, channels.size());

    for (int c=0; c<channels.size(); c++) {
      Map<String, Object> channel = channels.get(c);
      assertEquals(names[c], channel.get("label"));
    }
  }

  /**
   * Make sure OMERO metadata is not written when the
   * "--no-minmax" flag is used.
   */
  @Test
  public void testNoOMERO() throws Exception {
    input = getTestFile("colors.ome.xml");
    assertTool("--no-minmax");

    for (int i=0; i<3; i++) {
      Group z = Group.open(store.resolve(String.valueOf(i)));
      assertNull(z.metadata().attributes().get("omero"));
    }
  }

  /**
   * Make sure no pixel data is written with the "--no-tiles" option.
   */
  @Test
  public void testNoTiles() throws Exception {
    // pick a large size, so test time will be affected if "--no-tiles"
    // isn't working as expected
    int x = 8192;
    int y = x * 2;
    input = fake("sizeX", String.valueOf(x), "sizeY", String.valueOf(y));
    assertTool("--no-tiles");

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    List<Map<String, Object>> datasets =
      (List<Map<String, Object>>) multiscale.get("datasets");

    for (int i=0; i<datasets.size(); i++) {
      String path = (String) datasets.get(i).get("path");
      // TODO
      /*
      FileSystemStore store =
        new FileSystemStore(output.resolve("0").resolve(path));

      // empty key and .zarray
      assertEquals(store.getKeysEndingWith("").size(), 2);
      */

      Array array = Array.open(store.resolve("0", path));
      assertArrayEquals(new long[] {1, 1, 1, y, x}, array.metadata().shape);

      y /= 2;
      x /= 2;
    }

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());
  }

  /**
   * Convert a plate with default options.
   * The output should be compliant with OME Zarr HCS.
   */
  @Test
  public void testHCSMetadataNoAcquisitions() throws Exception {
    input = getTestFile("A1-B1-only-no-acqs.xml");
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 1;

    // Only two rows are filled out with one column each (two Wells total)
    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("A", Arrays.asList("1"));
    plateMap.put("B", Arrays.asList("1"));
    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 2, 2);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    assertEquals(fieldCount, plate.getInt("field_count"));
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertFalse(plate.containsKey("acquisitions"));

    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    assertEquals(2, wells.size());
    for (Map<String, Object> well : wells) {
      int row = ((Number) well.get("rowIndex")).intValue();
      int col = ((Number) well.get("columnIndex")).intValue();
      String rowName = rows.get(row).get("name").toString();
      String colName = columns.get(col).get("name").toString();

      String wellPath = well.get("path").toString();
      assertEquals(rowName + "/" + colName, wellPath);

      Group wellGroup = Group.open(store.resolve(wellPath));
      Map<Integer, Integer> wellAcquisitions = new HashMap<Integer, Integer>();
      checkWell(wellGroup, fieldCount, wellAcquisitions);
    }

    // check OME metadata
    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfPlateList());
  }

  /**
   * Plate defined with no linked images.
   */
  @Test
  public void testEmptyPlate() throws Exception {
    input = getTestFile("empty-plate.ome.xml");
    assertTool();

    Group z = Group.open(store.resolve());

    // Check dimensions and block size for consistency
    // with non-HCS layout
    Array series0 = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 4, 6}, series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1, 4, 6}, series0.metadata().chunkShape());

    // Check OME metadata to make sure the empty plate was preserved
    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfPlateList());
  }

  /**
   * 96 well plate with only well E6.
   */
  @Test
  public void testSingleWell() throws IOException, ZarrException {
    input = getTestFile("E6-only.ome.xml");
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 1;

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("E", Arrays.asList("6"));

    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 2, 2);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    assertEquals(fieldCount, plate.getInt("field_count"));
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> acquisitions =
      (List<Map<String, Object>>) plate.get("acquisitions");
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertEquals(1, acquisitions.size());
    assertEquals(0, acquisitions.get(0).get("id"));

    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    assertEquals(1, wells.size());
    Map<String, Object> well = wells.get(0);
    String wellPath = (String) well.get("path");
    assertEquals("E/6", wellPath);
    assertEquals(4, ((Number) well.get("rowIndex")).intValue());
    assertEquals(5, ((Number) well.get("columnIndex")).intValue());

    // check well metadata
    Group wellGroup = Group.open(store.resolve(wellPath));
    Map<Integer, Integer> wellAcquisitions = new HashMap<Integer, Integer>();
    wellAcquisitions.put(0, 0);
    checkWell(wellGroup, fieldCount, wellAcquisitions);
  }

  /**
   * 96 well plate with only wells C4 and H2 with and without the "Rows"
   * attribute populated on the plate, as well as with and without the "Columns"
   * attribute populated on the plate.
   * @param resourceName parameterized XML file to use for the test case
   */
  @ParameterizedTest
  @ValueSource(strings = {
    "C12-H2-only.ome.xml",
    "C12-H2-only-no-rows.ome.xml",
    "C12-H2-only-no-columns.ome.xml"
  })
  public void testTwoWells(String resourceName)
    throws IOException, ZarrException
  {
    input = getTestFile(resourceName);
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 1;

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("C", Arrays.asList("12"));
    plateMap.put("H", Arrays.asList("2"));
    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 2, 2);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    assertEquals(fieldCount, plate.getInt("field_count"));
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> acquisitions =
      (List<Map<String, Object>>) plate.get("acquisitions");
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertEquals(1, acquisitions.size());
    assertEquals(0, acquisitions.get(0).get("id"));

    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    assertEquals(2, wells.size());
    Map<String, Object> well = wells.get(0);
    String wellPath = (String) well.get("path");
    assertEquals("C/12", wellPath);
    assertEquals(2, ((Number) well.get("rowIndex")).intValue());
    assertEquals(11, ((Number) well.get("columnIndex")).intValue());
    Group wellGroup = Group.open(store.resolve(wellPath));
    Map<Integer, Integer> wellAcquisitions = new HashMap<Integer, Integer>();
    wellAcquisitions.put(0, 0);
    checkWell(wellGroup, fieldCount, wellAcquisitions);

    well = wells.get(1);
    wellPath = (String) well.get("path");
    assertEquals("H/2", wellPath);
    assertEquals(7, ((Number) well.get("rowIndex")).intValue());
    assertEquals(1, ((Number) well.get("columnIndex")).intValue());
    wellGroup = Group.open(store.resolve(wellPath));
    checkWell(wellGroup, fieldCount, wellAcquisitions);
  }

  /**
   * 96 well plate with all wells in row F.
   */
  @Test
  public void testOnePlateRow() throws IOException, ZarrException {
    input = getTestFile("row-F-only.ome.xml");
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 1;

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("F", Arrays.asList(
      "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"));
    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 2, 2);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    assertEquals(fieldCount, plate.getInt("field_count"));
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> acquisitions =
      (List<Map<String, Object>>) plate.get("acquisitions");
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertEquals(1, acquisitions.size());
    assertEquals(0, acquisitions.get(0).get("id"));

    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    assertEquals(colCount, wells.size());
    for (int col=0; col<wells.size(); col++) {
      Map<String, Object> well = wells.get(col);
      String wellPath = (String) well.get("path");
      String colName = columns.get(col).get("name").toString();
      assertEquals("F/" + colName, wellPath);
      assertEquals(5, ((Number) well.get("rowIndex")).intValue());
      assertEquals(col, ((Number) well.get("columnIndex")).intValue());
      Group wellGroup = Group.open(store.resolve(wellPath));
      Map<Integer, Integer> wellAcquisitions = new HashMap<Integer, Integer>();
      wellAcquisitions.put(0, 0);
      checkWell(wellGroup, fieldCount, wellAcquisitions);
    }
  }

  /**
   * 96 well plate with only well E6 with two acquisitions.
   */
  @Test
  public void testSingleWellTwoAcquisitions()
    throws IOException, ZarrException
  {
    input = getTestFile("E6-only-two-acqs.xml");
    assertTool();

    Group z = Group.open(store.resolve());

    int rowCount = 8;
    int colCount = 12;
    int fieldCount = 3;

    Map<String, List<String>> plateMap = new HashMap<String, List<String>>();
    plateMap.put("E", Arrays.asList("6"));

    checkPlateGroupLayout(output, rowCount, colCount,
      plateMap, fieldCount, 2, 2);

    // check plate/well level metadata
    Attributes plate = z.metadata().attributes().getAttributes("plate");
    assertEquals(fieldCount, plate.getInt("field_count"));
    assertEquals(getNGFFVersion(), plate.get("version"));

    List<Map<String, Object>> acquisitions =
      (List<Map<String, Object>>) plate.get("acquisitions");
    List<Map<String, Object>> rows =
      (List<Map<String, Object>>) plate.get("rows");
    List<Map<String, Object>> columns =
      (List<Map<String, Object>>) plate.get("columns");
    List<Map<String, Object>> wells =
      (List<Map<String, Object>>) plate.get("wells");

    assertEquals(2, acquisitions.size());
    assertEquals(0, acquisitions.get(0).get("id"));
    assertEquals(1, acquisitions.get(1).get("id"));

    assertEquals(rows.size(), rowCount);
    assertEquals(columns.size(), colCount);

    assertEquals(1, wells.size());
    Map<String, Object> well = wells.get(0);
    String wellPath = (String) well.get("path");
    assertEquals("E/6", wellPath);
    assertEquals(4, ((Number) well.get("rowIndex")).intValue());
    assertEquals(5, ((Number) well.get("columnIndex")).intValue());

    // check well metadata
    Group wellGroup = Group.open(store.resolve(wellPath));
    Map<Integer, Integer> wellAcquisitions = new HashMap<Integer, Integer>();
    wellAcquisitions.put(0, 0);
    wellAcquisitions.put(1, 1);
    wellAcquisitions.put(2, null);
    checkWell(wellGroup, fieldCount, wellAcquisitions);
  }

  /**
   * Convert an RGB image.  Ensure that the Channels are correctly split.
   */
  @Test
  public void testRGBChannelSeparator() throws Exception {
    input = fake("sizeC", "3", "rgb", "3");
    assertTool();

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());
    Pixels pixels = ome.getImage(0).getPixels();
    assertEquals(3, pixels.sizeOfChannelList());
  }

  /**
   * Check that a root group and attributes are created and populated.
   */
  @Test
  public void testRootGroup() throws Exception {
    input = fake();
    assertTool();

    assertTrue(Files.exists(output.resolve(".zattrs")));
    assertTrue(Files.exists(output.resolve(".zgroup")));
  }

  /**
   * Convert with the --no-root-group option.  Conversion should succeed but
   * no root group or attributes should be created or populated.
   */
  @Test
  public void testNoRootGroupOption() throws Exception {
    input = fake();
    assertTool("--no-root-group");

    assertTrue(!Files.exists(output.resolve(".zattrs")));
    assertTrue(!Files.exists(output.resolve(".zgroup")));
  }

  /**
   * Check that a OME metadata is exported.
   */
  @Test
  public void testOmeMetaExportOption() throws Exception {
    input = fake();
    assertTool();

    assertTrue(Files.exists(
      output.resolve("OME").resolve("METADATA.ome.xml")));
  }

  /**
   * Convert with the --no-ome-meta-export option.  Conversion should succeed,
   * but no OME metadata should be exported.
   */
  @Test
  public void testNoOmeMetaExportOption() throws Exception {
    input = fake();
    assertTool("--no-ome-meta-export");

    assertTrue(!Files.exists(
      output.resolve("OME").resolve("METADATA.ome.xml")));
    assertTrue(!Files.exists(
      output.resolve("OME").resolve(".zattrs")));
  }

  /**
   * Convert with the "--no-original-metadata" option.
   * Conversion should succeed and OME-XML should be written,
   * but there should be no original metadata annotations despite
   * original metadata being present in the input data.
   */
  @Test
  public void testNoOriginalMetadata() throws Exception {
    Map<String, String> originalMetadata = new HashMap<String, String>();
    originalMetadata.put("key1", "value1");
    originalMetadata.put("key2", "value2");

    input = fake(null, null, originalMetadata);
    assertTool("--no-original-metadata");
    Path omexml = output.resolve("OME").resolve("METADATA.ome.xml");
    StringBuilder xml = new StringBuilder();
    Files.lines(omexml).forEach(v -> xml.append(v));

    OMEXMLService service =
      new ServiceFactory().getInstance(OMEXMLService.class);
    OMEXMLMetadata retrieve =
      (OMEXMLMetadata) service.createOMEXMLMetadata(xml.toString());
    Hashtable convertedMetadata = service.getOriginalMetadata(retrieve);
    assertEquals(convertedMetadata, null);
  }

  /**
   * Convert with the --use-existing-resolutions option.  Conversion should
   * produce multiscales matching the input resolution numbers and scale.
   */
  @Test
  public void testUseExistingResolutions() throws Exception {
    int resolutionCount = 3;
    int resolutionScale = 4;
    int sizeX = 2048;
    int sizeY = 1024;
    input = fake("sizeX", ""+sizeX+"", "sizeY", ""+sizeY+"",
        "resolutions", ""+resolutionCount+"",
        "resolutionScale", ""+resolutionScale+"");
    assertTool("--use-existing-resolutions");
    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(resolutionCount, datasets.size());

    List<Map<String, Object>> axes =
      (List<Map<String, Object>>) multiscale.get("axes");
    checkAxes(axes, "TCZYX", null);

    for (int i = 0; i < resolutionCount; i++) {
      Map<String, Object> dataset = datasets.get(i);
      String path = (String) dataset.get("path");
      assertEquals(String.valueOf(i), path);
      Array series = Array.open(store.resolve("0", path));
      assertArrayEquals(
        new long[] {1, 1, 1, sizeY, sizeX}, series.metadata().shape);
      sizeY /= resolutionScale;
      sizeX /= resolutionScale;

      List<Map<String, Object>> transforms =
        (List<Map<String, Object>>) dataset.get("coordinateTransformations");
      assertEquals(1, transforms.size());
      Map<String, Object> scale = transforms.get(0);
      assertEquals("scale", scale.get("type"));
      List<Double> axisValues = (List<Double>) scale.get("scale");

      assertEquals(5, axisValues.size());
      double factor = Math.pow(resolutionScale, i);
      // X and Y are the only dimensions that are downsampled,
      // so the TCZ physical scales remain the same across all resolutions
      assertEquals(axisValues, Arrays.asList(new Double[] {
        1.0, 1.0, 1.0, factor, factor}));
    }
  }

  /**
   * Convert without the --use-existing-resolutions option.  Conversion should
   * ignore the input resolution numbers and scale.
   */
  @Test
  public void testIgnoreExistingResolutions() throws Exception {
    int resolutionCount = 3;
    int resolutionScale = 4;
    int sizeX = 2048;
    int sizeY = 1024;
    input = fake("sizeX", ""+sizeX+"", "sizeY", ""+sizeY+"",
        "resolutions", ""+resolutionCount+"",
        "resolutionScale", ""+resolutionScale+"");
    assertTool();
    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(4, datasets.size());
    for (int i = 0; i < 4; i++) {
      String path = (String) datasets.get(i).get("path");
      Array series = Array.open(store.resolve("0", path));
      assertArrayEquals(
        new long[] {1, 1, 1, sizeY, sizeX},
        series.metadata().shape);
      sizeY /= 2;
      sizeX /= 2;
    }
  }

  /**
   * Convert with too many resolutions for the input XY size.
   * The resolution count should automatically be reduced.
   */
  @Test
  public void testTooManyResolutions() throws Exception {
    int resolutionCount = 20;
    int expectedResolutionCount = 6;
    int sizeX = 8192;
    int sizeY = 8192;
    input = fake("sizeX", String.valueOf(sizeX),
      "sizeY", String.valueOf(sizeY));
    assertTool("--resolutions", String.valueOf(resolutionCount));

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(expectedResolutionCount, datasets.size());
    for (int i = 0; i < datasets.size(); i++) {
      String path = (String) datasets.get(i).get("path");
      Array series = Array.open(store.resolve("0", path));
      assertArrayEquals(
        new long[] {1, 1, 1, sizeY, sizeX},
        series.metadata().shape);
      sizeY /= 2;
      sizeX /= 2;
    }
  }

  /**
   * Test with one dimension significantly larger than the other.
   */
  @Test
  public void testLongNarrowImage() throws Exception {
    int sizeX = 2048;
    int sizeY = 3;
    int expectedResolutionCount = 2;
    input = fake("sizeX", String.valueOf(sizeX),
      "sizeY", String.valueOf(sizeY));
    assertTool();

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(expectedResolutionCount, datasets.size());
    for (int i = 0; i < datasets.size(); i++) {
      String path = (String) datasets.get(i).get("path");
      Array series = Array.open(store.resolve("0", path));
      assertArrayEquals(
        new long[] {1, 1, 1, sizeY, sizeX},
        series.metadata().shape);
      sizeY /= 2;
      sizeX /= 2;
    }
  }

  /**
   * Convert with the --chunk_depth option. Conversion should produce
   * chunk sizes matching the provided input
   *
   * @param xyzct array of dimensions to be used for the input file
   * @param dimOrder the dimensionOrder to be used for the input file
   */
  @ParameterizedTest
  @MethodSource("getDimensions")
  public void testChunkWriting(int[] xyzct, String dimOrder) throws Exception {
    int chunkDepth = 16;
    input = fake("sizeX", ""+xyzct[0]+"", "sizeY", ""+xyzct[1]+"",
        "sizeZ", ""+xyzct[2]+"", "sizeC", ""+xyzct[3]+"",
        "sizeT", ""+xyzct[4]+"", "dimOrder", dimOrder);
    assertTool("--chunk_depth", ""+chunkDepth+"");
    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");

    for (int i = 0; i < datasets.size(); i++) {
      String path = (String) datasets.get(i).get("path");
      Array series = Array.open(store.resolve("0", path));

      assertArrayEquals(new int[] {1, 1, chunkDepth, xyzct[0], xyzct[1]},
          series.metadata().chunkShape());
      xyzct[0] /= 2;
      xyzct[1] /= 2;
    }
  }

  /**
   * Convert with the --chunk_depth option larger than sizeZ. Conversion
   * should produce chunk sizes matching the sizeZ
   */
  @Test
  public void testChunkSizeTooBig() throws Exception {
    int sizeZ = 8;
    int chunkDepth = 16;
    int sizeX = 512;
    int sizeY = 512;
    input = fake("sizeX", ""+sizeX+"", "sizeY", ""+sizeY+"",
        "sizeZ", ""+sizeZ+"");
    assertTool("--chunk_depth", ""+chunkDepth+"");
    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");

    for (int i = 0; i < datasets.size(); i++) {
      String path = (String) datasets.get(i).get("path");
      Array series = Array.open(store.resolve("0", path));

      assertArrayEquals(new int[] {1, 1, sizeZ, sizeX, sizeY},
          series.metadata().chunkShape());
      sizeX /= 2;
      sizeY /= 2;
    }
  }

  /**
   * Convert an image to produce  a smallest resolution of dimensions 32x32.
   */
  @Test
  public void testMinSizeExact() throws Exception {
    input = fake();
    assertTool("--target-min-size", "32");

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(datasets.size(), 5);

    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, array.metadata().shape);
    array = Array.open(store.resolve("0", "4"));
    assertArrayEquals(new long[] {1, 1, 1, 32, 32}, array.metadata().shape);
  }

  /**
   * Convert an image to produce a smallest resolution of dimensions 16x16.
   */
  @Test
  public void testMinSizeThreshold() throws Exception {
    input = fake();
    assertTool("--target-min-size", "30");

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(datasets.size(), 6);

    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 512}, array.metadata().shape);
    array = Array.open(store.resolve("0", "5"));
    assertArrayEquals(new long[] {1, 1, 1, 16, 16}, array.metadata().shape);
  }

  /**
   * Convert an image to produce a smallest resolution of dimensions 32x16.
   */
  @Test
  public void testMinSizeAsymmetricExact() throws Exception {
    input = fake("sizeX", "1024");
    assertTool("--target-min-size", "32");

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(datasets.size(), 6);

    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 512, 1024}, array.metadata().shape);
    array = Array.open(store.resolve("0", "5"));
    assertArrayEquals(new long[] {1, 1, 1, 16, 32}, array.metadata().shape);
  }

  /**
   * Convert an image to produce a smallest resolution of dimensions 8x16.
   */
  @Test
  public void testMinSizeAsymmetricThreshold() throws Exception {
    input = fake("sizeY", "1024");
    assertTool("--target-min-size", "30");

    List<Map<String, Object>> multiscales = getMultiscales("0");

    Map<String, Object> multiscale = multiscales.get(0);
    checkMultiscale(multiscale, "image");
    List<Map<String, Object>> datasets =
              (List<Map<String, Object>>) multiscale.get("datasets");
    assertEquals(datasets.size(), 7);

    Array array = Array.open(store.resolve("0", "0"));
    assertArrayEquals(new long[] {1, 1, 1, 1024, 512}, array.metadata().shape);
    array = Array.open(store.resolve("0", "6"));
    assertArrayEquals(new long[] {1, 1, 1, 16, 8}, array.metadata().shape);
  }

  /**
   * Check that --keep-memo-files works as expected.
   */
  @Test
  public void testMemoFiles() throws Exception {
    // make sure a memo file is created
    // by default the fake init time is too small
    input = fake("sleepInitFile", "1000");
    assertTool("--debug", "--keep-memo-files");

    Memoizer m = new Memoizer();
    File memoFile = m.getMemoFile(input.toString());
    assertTrue(memoFile.exists());

    // make sure the existing memo file is not deleted
    assertTool("--overwrite");
    assertTrue(memoFile.exists());

    // now delete the memo file and make sure that
    // a clean conversion doesn't leave a memo file around
    memoFile.delete();
    assertTool("--overwrite");
    assertFalse(memoFile.exists());
  }

  /**
   * Check that setting options via API instead of command line arguments
   * works as expected.
   */
  @Test
  public void testOptionsAPI() throws Exception {
    input = fake("series", "2", "sizeX", "4096", "sizeY", "4096");

    Converter apiConverter = new Converter();
    CommandLine cmd = new CommandLine(apiConverter);
    cmd.parseArgs(); // this sets default values for all options

    apiConverter.setInputPath(input.toString());
    apiConverter.setOutputPath(output.toString());
    apiConverter.setSeriesList(Collections.singletonList(1));
    apiConverter.setTileWidth(128);
    apiConverter.setTileHeight(128);

    apiConverter.call();
    store = new FilesystemStore(output);

    Group z = Group.open(store.resolve());
    Group omeGroup = Group.open(store.resolve("OME"));
    String[] groupMap =
      omeGroup.metadata().attributes().getArray("series", String.class);
    assertEquals(groupMap.length, 1);
    assertEquals(groupMap[0], "0");

    OME ome = getOMEMetadata();
    assertEquals(1, ome.sizeOfImageList());

    // Check series 1 dimensions and special pixels
    Array series0 = Array.open(store.resolve("0", "0"));
    int[] shape = new int[] {1, 1, 1, 4096, 4096};
    assertArrayEquals(Utils.toLongArray(shape), series0.metadata().shape);
    assertArrayEquals(
      new int[] {1, 1, 1,
      apiConverter.getTileHeight(),
      apiConverter.getTileWidth()},
      series0.metadata().chunkShape());
    checkSpecialPixels(1, 1, 1, 1, shape, series0);
    try {
      Array.open(store.resolve("1", "0"));
      fail("Array exists!");
    }
    catch (IOException e) {
      // Pass
    }
  }

  /**
   * Check that setting and resetting options via API will reset options to
   * their default values.
   */
  @Test
  public void testResetOptions() throws Exception {
    input = fake("series", "2", "sizeX", "4096", "sizeY", "4096");

    Converter apiConverter = new Converter();
    CommandLine cmd = new CommandLine(apiConverter);
    cmd.parseArgs(); // this sets default values for all options

    apiConverter.setInputPath(input.toString());
    apiConverter.setOutputPath(output.toString());
    apiConverter.setSeriesList(Collections.singletonList(1));
    apiConverter.setTileWidth(128);
    apiConverter.setTileHeight(128);

    assertEquals(apiConverter.getInputPath(), input.toString());
    assertEquals(apiConverter.getOutputPath(), output.toString());
    assertEquals(apiConverter.getSeriesList(), Collections.singletonList(1));
    assertEquals(apiConverter.getTileWidth(), 128);
    assertEquals(apiConverter.getTileHeight(), 128);

    apiConverter.call(); // do a conversion

    cmd.parseArgs(); // this should reset default values for all options

    assertEquals(apiConverter.getInputPath(), null);

    apiConverter.setInputPath(input.toString());

    assertEquals(apiConverter.getInputPath(), input.toString());
    assertEquals(apiConverter.getOutputPath(), null);
    assertEquals(apiConverter.getSeriesList().size(), 0);
    assertEquals(apiConverter.getTileWidth(), 1024);
    assertEquals(apiConverter.getTileHeight(), 1024);
  }

  /**
   * @param root dataset root path
   * @param rowCount total rows the plate could contain
   * @param colCount total columns the plate could contain
   * @param validPaths map of row paths vs. list of column paths containing data
   * @param fieldCount number of fields per well
   * @param x image width
   * @param y image height
   */
  private void checkPlateGroupLayout(Path root, int rowCount, int colCount,
    Map<String, List<String>> validPaths, int fieldCount, int x, int y)
    throws IOException, ZarrException
  {
    // check valid group layout
    // OME (OME-XML metadata) folder, .zattrs (Plate), .zgroup (Plate) and rows
    assertEquals(validPaths.size() + 3, Files.list(root).count());

    // for every row in the overall plate,
    // if there are any wells with data in the row, the row path must exist
    // if there are no wells with data in the row, the row path cannot exist
    for (int row=0; row<rowCount; row++) {
      String rowString = String.format("%s", 'A' + row);
      if (validPaths.containsKey(rowString)) {
        Path rowPath = root.resolve(rowString);
        // .zgroup (Row) and columns
        List<String> validColumns = validPaths.get(rowString);
        assertEquals(validColumns.size() + 1, Files.list(rowPath).count());

        // for every column in the overall plate,
        // if this row/column is a well with data, the column path must exist
        // otherwise, the column path cannot exist
        for (int col=0; col<colCount; col++) {
          String colString = Integer.toString(col + 1);
          if (validColumns.contains(colString)) {
            Path colPath = rowPath.resolve(colString);
            // .zattrs (Column/Image), .zgroup (Column/Image) and fields
            assertEquals(fieldCount + 2, Files.list(colPath).count());
            for (int field=0; field<fieldCount; field++) {
              // append resolution index
              Array series0 = Array.open(store.resolve(
                rowString, colString, String.valueOf(field), "0"));
              assertArrayEquals(
                new long[] {1, 1, 1, y, x}, series0.metadata().shape);
              assertArrayEquals(
                new int[] {1, 1, 1, y, x}, series0.metadata().chunkShape());
            }
          }
          else {
            assertFalse(rowPath.resolve(colString).toFile().exists());
          }
        }
      }
      else {
        assertFalse(root.resolve(rowString).toFile().exists());
      }
    }
  }

  private void checkWell(
      Group wellGroup, int fieldCount,
      Map<Integer, Integer> wellAcquisitions) throws IOException, ZarrException
  {
    Attributes well = wellGroup.metadata().attributes().getAttributes("well");
    List<Map<String, Object>> images =
        (List<Map<String, Object>>) well.get("images");
    assertEquals(fieldCount, images.size());

    for (int i=0; i<fieldCount; i++) {
      Map<String, Object> field = images.get(i);
      assertEquals(field.get("path"), String.valueOf(i));
      Integer acquisition = wellAcquisitions.getOrDefault(i, null);
      if (acquisition == null) {
        assertFalse(field.containsKey("acquisition"));
      }
      else {
        assertEquals(acquisition, field.get("acquisition"));
      }
    }
  }

  private List<Map<String, Object>> getMultiscales(String group)
    throws IOException, ZarrException
  {
    Group seriesGroup = Group.open(store.resolve(group));
    return (List<Map<String, Object>>) seriesGroup.metadata().attributes().get(
      "multiscales");
  }

}
