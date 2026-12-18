# Test files of GDAL

`files/` holds TIFF and JPEG 2000 files of GDAL's own tests: copies from `autotest/gcore/data` and `autotest/gdrivers/data` of GDAL 3.12.2 (tag `v3.12.2` of <https://github.com/OSGeo/gdal>), at the paths they have there.
The test in `src/gdal_corpus.rs` of this crate reads each of them with the reader and with GDAL.
`expected.tsv` lists what is expected of each file, `expected_j2k_native.tsv` the same with the JPEG 2000 decoder `j2k-native`; the documentation of `src/gdal_corpus.rs` says how the test works and how to write the lists anew.

## Which files

Every file of the two folders that starts as a TIFF or a JPEG 2000 file, whatever its name, except:

- files with the same content as another one (294 files, mostly the stubs of GDAL's Sentinel-2 tests): the first by path is kept;
- `gdrivers/data/wcs/` (72 files): saved responses of map servers of others;
- TIFFs in strips, which the reader refuses and whose only check is that refusal (279 files): five are kept, `gcore/data/byte.tif`, `bigtiff_two_strip_be_long8.tif`, `seperate_strip.tif`, `tiff_dos_strip_chop.tif` and `strip_larger_than_2GB_header.tif`;
- `gcore/data/sasha.tif`: a photo with a copyright note in its EXIF data;
- `gdrivers/data/jpeg2000/ll.jp2`: its metadata state licence and property right constraints;
- `gdrivers/data/jpeg2000/IMG_md_ple_R1C1.jp2`, `IMG_md_pneo_R1C1.jp2` and `gdrivers/data/dimap2/` (11 files): named after products of commercial satellites.

The files next to them that GDAL reads with them (`.aux`, `.rrd`, world files) are not here: the test reads each file alone.

Several files are broken on purpose or come from fuzzers (`ossfuzz_*`, `excessive-memory-*`, `*_truncated*`, `*corrupted*`).
They are data for the reader's error paths.

## Licence

GDAL is under an MIT style licence.
Of its test data, `autotest/README.md` says:

> The GDAL Team makes every effort to assure that all sample data files available from GDAL download server (http://download.osgeo.org/gdal/data/) and test data files used in GDAL Autotest package (https://github.com/OSGeo/gdal/tree/master/autotest) are available as public and freely redistributable geodata.

`gcore/data/test_hgrid_with_subgrid.tif` is under the Open Government Licence of Canada.
The origin of the single files was not traced further.
