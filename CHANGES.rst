Release history
---------------

1.8.2
++++++++++++++++++

- Updated GDAL dataset opening to use DuckDB's custom VSI file system prefix for all file paths.
- The function `RT_Read` now supports bounding box parameters (`x_min`, `y_min`, `x_max`, `y_max`) to prefilter the raster data.
- The function `RT_GdalConfig` now fails when `lock_configuration` is set.

1.8.1
++++++++++++++++++

- New `RT_OverviewRasterValueArray` function to return the values in all bands of a raster at the specified pixel coordinates (column, row) and overview level.
- New `RT_OverviewCoordValueArray` function to return the values in all bands of a raster at the specified world coordinates (x, y) and overview level.

1.8.0
++++++++++++++++++

- New `RT_RasterValueArray` function to return the values in all bands of a raster at the specified pixel coordinates (column, row).
- New `RT_CoordValueArray` function to return the values in all bands of a raster at the specified world coordinates (x, y).

1.7.1
++++++++++++++++++

- Performance improvement of the `RT_ReadCells` function when creating geometry values for the cells.

1.7.0
++++++++++++++++++

- Updated extension for DuckDB 2.0.0

1.6.4
++++++++++++++++++

- Performance improvement in the pushdown of filter expressions.

1.6.3
++++++++++++++++++

- New optional parameter to calculate approximate statistics in the `RT_RasterStats` function.
- New optional parameter to pass the coordinate pairs (x, y) to the `RT_RasterValues` function as a single array of two-element coordinate pairs.
- New optional parameter to pass the coordinate pairs (x, y) to the `RT_CoordValues` function as a single array of two-element coordinate pairs.

1.6.2
++++++++++++++++++

- Fix the management of NODATA values in Cube binary functions.
- New optional parameter `r_nodata` to specify the NODATA value for the result of Cube binary operations.
- The `RT_CubeDivide` function returns NODATA when divisor is zero.

1.6.1
++++++++++++++++++

- Function `RT_ReadCells` accepts a bounding box (`x_min`, `y_min`, `x_max`, `y_max` parameters) as an optional parameter to prefilter the raster cells.
- Functions `RT_RasterValue` and `RT_RasterValues` accept multiple raster file paths as input.
- Functions `RT_CoordValue` and `RT_CoordValues` accept multiple raster file paths as input.

1.6.0
++++++++++++++++++

- New `RT_Metadata` function to retrieve metadata of a raster file as a JSON string.
- Functions `RT_RasterValue` and `RT_RasterValues` accept a raster file path as input as well.
- Functions `RT_CoordValue` and `RT_CoordValues` accept a raster file path as input as well.
- New `RT_Stats` function to calculate statistics for a specific band of a raster, optionally within a geometry.

1.5.1
++++++++++++++++++

- Fix SELECT count(*) statement when using WHERE clauses.

1.5.0
++++++++++++++++++

- New `RT_Create` function to create a new raster file with specified parameters (CRS, BBOX, raster size, number of bands, data type, nodata value, etc.).

1.4.0
++++++++++++++++++

- Add `lerc`, `webp` and `zstd` encoding to Gtiff reader.
- New `ignore_nodata` parameter in the `RT_ReadCells` function. It allows to ignore cells with nodata values when reading raster data.

1.3.0
++++++++++++++++++

- New option `warp_options` in the `RT_Read` and `RT_ReadCells` functions to reproject or warp the raster using GDAL Warp options (https://gdal.org/en/stable/programs/gdalwarp.html).

1.2.0
++++++++++++++++++

- New option in the `RT_CubeStats` function to calculate statistics for a specific band (0-based index) in a set of datacubes, but only for those valid (non-nodata) cells that fall within a geometry (Zonal statistics).
- New option in the `RT_CubeStats_Agg` aggregate function to calculate statistics for a specific band (0-based index) in a set of datacubes, but only for those valid (non-nodata) cells that fall within a geometry (Zonal statistics).

1.1.0
++++++++++++++++++

- New `RT_ReadCells` function to read a raster file at the pixel level, returning one row per value cell in the raster.
- New `RT_CoordValue` & `RT_CoordValue_Agg` functions, to extract the value of a specific band at a given world coordinate (x, y)
- New `RT_RasterValue` & `RT_RasterValue_Agg` functions, to extract the value of a specific band at a given pixel coordinate (col, row).
- The `RT_Read` function now supports globbing patterns to read multiple files as a mosaic (e.g. `RT_Read('/path/to/tiles/*.tif')`).
- Breaking changes in the spatial functions; mapping between pixel and spatial coordinates is now performed using the `metadata` column.
- New `RT_CubeStats_Agg` aggregate function to calculates statistics for a specific band (0-based index) in a set of datacubes.

1.0.0
++++++++++++++++++

- Initial release of DuckDB Raster Extension for the community.

0.9.0
++++++++++++++++++

- Support for DuckDB FileSystem API to read remote files (e.g. S3, GCS, Azure).

0.8.0
++++++++++++++++++

- New `RT_CubeBounds` function to compute the bounding box of the valid (non-no-data) cells in the input data cube and return it as a geometry.
- New `RT_CubeNullOrEmpty` function to check if a data cube is null or empty (i.e. has no valid cells).

0.7.0
++++++++++++++++++

+ New `RT_CubeSetNoData` function to set a new nodata value for a datacube.
+ Add compression formats for the BLOB databand columns (`SNAPPY`, `GZIP`, `ZSTD`, `LZ4`).

0.6.0
++++++++++++++++++

- `RT_Read` supports to load multiple files as a mosaic using a VRT dataset.
- New `RT_CubeFill` function to fill unconditionally a datacube with a specified value.
- New spatial function `RT_CubePolygonize` to perform polygonization on datacubes using geometries.
- New spatial function `RT_CubeBurn` to fill a datacube with a specified value inside a given geometry.
- New spatial function `RT_CubeClip` to clip a datacube with a specified value outside a given geometry.
- New `RT_CubeStats` function to calculate statistics for a specific band of a data cube.

0.5.1
++++++++++++++++++

- New `RT_Cube2Type<TYPE>` functions to transform a datacube column to another data type.

0.5.0
++++++++++++++++++

- New cast functions to convert between a data band column into an ARRAY of the corresponding element type.
- Rename `RT_Blob2Array<TYPE>` functions to `RT_Cube2Array<TYPE>` for consistency.
- New `RT_Array2Cube` functions to transform ARRAYS of the corresponding type into data band BLOBs.
- New unary functions and binary operations (e.g. `+`, `-`, `*`, `/`) with proper handling of nodata values for data cubes.

0.4.0
++++++++++++++++++

- Add support for writing raster files using the `COPY` command in DuckDB.
- Update to GDAL 3.12.3 & support for more raster formats.
- Fix `RT_Read` function to handle nodata values NaN correctly.

0.3.1
++++++++++++++++++

- Fixed function `RT_Read` when reading big raster files.
- Added `skip_empty_tiles` parameter to `RT_Read` to skip empty tiles (It checks `GDAL_DATA_COVERAGE_STATUS_DATA` flag if supported).

0.3.0
++++++++++++++++++

- The function `RT_Read` supports Filter pushdown.

0.2.0
++++++++++++++++++

- New `RT_Blob2Array<TYPE>` functions to transform the data band BLOBs into ARRAYS of the corresponding type.

0.1.0
++++++++++++++++++

- First release as DuckDB Community Extension.
