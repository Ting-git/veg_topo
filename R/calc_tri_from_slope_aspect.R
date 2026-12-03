#' Calculate Topographic Radiation Index (TRI) from DEM
#'
#' This function processes a DEM to compute slope, aspect, and topographic
#' radiation index (TRI) for a given region. It handles resampling to a target
#' grid and performs parallel computation of solar radiation.
#'
#' @param input_dem A SpatRaster or file path to DEM data
#' @param aligned_raster Optional target raster template for resampling (default: NULL)
#' @param chunk_size Number of rows per chunk for parallel processing (default: 1000)
#' @param workers Number of CPU cores for parallel computation (default: 16)
#'
#' @return A list containing: tri, dem, slope, aspect
calc_tri_from_slope_aspect <- function(slope, aspect,
                     chunk_size = 1000, workers = 16) {

  # ---- Load DEM raster ----
  if (is.character(slope)) slope <- terra::rast(slope)
  if (!inherits(slope, "SpatRaster")) stop("slope must be a SpatRaster or valid file path.")

  if (is.character(aspect)) aspect <- terra::rast(aspect)
  if (!inherits(aspect, "SpatRaster")) stop("aspect must be a SpatRaster or valid file path.")

  # ---- Extract topography (slope and aspect) to data frame ----
  # IMPORTANT: Solar radiation calculation requires latitude in geographic
  # coordinates (-90 to 90). If slope/aspect rasters use a projected CRS,
  # compute latitude from the CRS projection first.
  df_topo <- as.data.frame(slope, xy = TRUE) |>
    left_join(as.data.frame(aspect, xy = TRUE), by = c("x", "y")) |>
    tidyr::drop_na()
  colnames(df_topo) <- c("lon", "lat", "slope", "aspect")
  message(sprintf("%d pixels are being calculated.", nrow(df_topo)))

  # ---- Compute solar radiation and TRI ----
  tictoc::tic()

  # Calculate flat-surface (horizontal) radiation for each latitude
  sw_meteoland_flat_vec <- unlist(ave(df_topo$lat, df_topo$lat,
                                      FUN = function(x) calc_meteoland_sw_in(x[1], 0, 0, 2020)))

  # Parallel computation of slope-adjusted radiation (split into chunks)
  df_topo_split <- split(df_topo, ceiling(1:nrow(df_topo) / chunk_size))

  sw_meteoland_surf_vec <- unlist(mclapply(df_topo_split, function(chunk) {
    calc_meteoland_sw_in(chunk$lat, chunk$slope, chunk$aspect, 2020)
  }, mc.cores = workers))

  sw_meteoland_surf_noproj_vec <- unlist(mclapply(df_topo_split, function(chunk) {
    calc_meteoland_sw_in_noproj(chunk$lat, chunk$slope, chunk$aspect, 2020)
  }, mc.cores = workers))


  # Calculate Topographic Radiation Index (TRI = slope radiation / flat radiation)
  df_topo <- df_topo |>
    mutate(
      sw_in_terrain_noproj = sw_meteoland_surf_noproj_vec,
      sw_in_terrain = sw_meteoland_surf_vec,
      tri = sw_meteoland_surf_vec / sw_meteoland_flat_vec
    )

  tri <- df_to_raster(df_topo, "lon", "lat", "tri",  slope)
  sw_in_terrain <- df_to_raster(df_topo, "lon", "lat", "sw_in_terrain", slope)
  sw_in_terrain_noproj <- df_to_raster(df_topo, "lon", "lat", "sw_in_terrain_noproj", slope)

  tictoc::toc()

  return(list(
    sw_in_terrain_noproj = sw_in_terrain_noproj,# Incoming shortwave radiaition received by an uneven surface without reprojecttion
    sw_in_terrain = sw_in_terrain, # Incoming shortwave radiaition received by an uneven surface
    tri = tri,                    # Topographic Radiation Index
    # dem = dem,                    # Digital Elevation Model (resampled)
    slope = slope,                # Slope in degrees
    aspect = aspect               # Aspect in degrees
  ))
}

# # ================= Example usage ==============================================
# library(terra)
# library(dplyr)
# library(parallel)
# source(here::here("R/config.R"))
# source(here::here("R/save_raster.R"))
# source(here::here("R/extent_to_tile_ids.R"))
# source(here::here("R/create_aligned_template.R"))
# source(here::here("R/calc_meteoland_sw_in.R"))
# source(here::here("R/df_to_raster.R"))
#
# # Set worker configuration based on system
# if (hostname == "dash") {
#   chunk_size <- 1000
#   workers <- 16
# } else {
#   chunk_size <- 10000
#   workers <- 100
# }
# message("→ Using ", workers, " workers and chunk_size = ", chunk_size, " for parallel processing.\n")
#
# # ---- Define region of interest and file configuration ----
# reg_extent <- ext(7.1, 7.53, 46.9, 47.19)
# reg_id <- "swiss"
# output_dir <- "/data_2/scratch/ting/veg_topo_data/data/TRI_rubens"
#
# # Create output directory if it doesn't exist
# if (!dir.exists(output_dir)) {
#   dir.create(output_dir, recursive = TRUE)
#   message("Directory created: ", output_dir)
# }
#
# # Define output file paths
# dem_file <- file.path(output_dir, paste0(reg_id, "_dem_30m.tif"))
# slope_file <- file.path(output_dir, paste0(reg_id, "_slope_30m.tif"))
# aspect_file <- file.path(output_dir, paste0(reg_id, "_aspect_30m.tif"))
# tri_file <- file.path(output_dir, paste0(reg_id, "_tri_30m.tif"))
#
# # ---- Prepare input DEM data and aligned raster grid ----
# # Create aligned raster template (30m resolution)
# grid_30m <- create_aligned_template(reg_extent, res_out = 0.00025)
#
# # Load DEM data (without cropping to avoid edge effects for slope/aspect calculation)
# input_dem <- extent_to_tile_ids(reg_extent, tile_size = 1, return_raster = TRUE,
#                                 source = "COP30", tiles_dir = COP30_dir, if_crop = FALSE)
#
# # ---- TRI calculation and saving ----
# # Run TRI calculation
# topo_vars <- calc_tri(input_dem, grid_30m, chunk_size, workers)
#
# # Save outputs
# save_raster(topo_vars$dem, dem_file)
# save_raster(topo_vars$slope, slope_file)
# save_raster(topo_vars$aspect, aspect_file)
# save_raster(topo_vars$tri, tri_file)
#
# # ---- Plot results for quick inspection ----
# plot(input_dem)
# plot(topo_vars$dem)
# plot(topo_vars$tri)
