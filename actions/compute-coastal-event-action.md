# ComputeCoastalEventAction

# Description
The Coastal Frequency Action computes storm risk as expected annual damages (EAD) for structures exposed to coastal events with a range of return periods. The hazard provider takes an adcirc node mesh to generate a MultiFrequencyCoastalEvent for each structure's location

# Implementation Details
The action generates a triangulated irregular network (TIN) from a list of ADCIRC nodes and edges (connections between nodes). For a given input point, the hazard provider determines which three nodes define the triangle the point is contained within. Barycentric interpolation of the hazard data for these three nodes is used to estimate the hazard at the input location for each return period (frequency) as a CoastalFrequencyEvent, and the results for all frequencies are combined and returned as a MultiFrequencyCoastalEvent.
# Process Flow
1. Initialize HazardProvider from input files (csv or HDF5)
2. Initialize StructureProvider
3. Initialize ResultsWriter
4. Calculate bounding box (bbox) for the HazardProvider 
5. Get MultiFrequencyCoastalEvent and compute losses for each structure in bbox. Compute calculates and reports event-level losses for each frequency event as well as total EAD. 

# Configuration

   ## Environment
   - there are no environment variables unique to `compute-coastal-frequency`

   ## Attributes

   ### Action

   #### Hazard Provider
   - **adcirc-grd**: path to the ADCIRC grid file (a csv or HDF5 file). Required.
   - **adcirc-swl**: path to the ADCIRC swl file (a csv or HDF5 file). Required.
   - **adcirc-hm0**: path to the ADCIRC hm0 file (HDF5 file). Required if using HDF5 files for grd and swl.

   #### Structure Provider
   - **Inventory**: path to the file containing the structure inventory. Required
   - **inventoryDriver**: OGR driver to use when opening inventory file. Required. Valid inputs are "GPKG" or "MILLIMAN". 
   - **tableName**: name of the layer within the inventory geopackage containing the inventory dataset. Required if inventoryDriver==GPKG.
   - **damage-functions**: json file containing damage functions for structures by occupancy type.

   results writer
   - **outputDriver**: OGR driver for writing results to file (e.g. "GPKG", "Parquet"). Required
   - **outputFileName**: Name of file to write results to. Required

   ### Global

   ## Inputs

   ### Action Level Input Data Sources


   ### Action Level Output Data Sources

   ## Outputs

      
# Configuration Examples
```json

```

# Outputs

   - Format

    - fields

    - field definitions

# Error Handling

# Usage Notes

# Future Enhancements

# Patterns and best practices