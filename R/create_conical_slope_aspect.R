create_conical_slope_aspect <- function(center_lon, center_lat, slope_angle_deg,
                                        output_file = NULL, window_size = 0.2,
                                        top_radius_m = 0) {
  # 1. 建立基础网格与栅格模板
  res <- 15 / 3600
  n <- floor(window_size / res)
  if (n %% 2 == 0) n <- n + 1

  half_dist_deg <- window_size / 2
  r <- terra::rast(
    nrows = n, ncols = n,
    xmin = center_lon - half_dist_deg, xmax = center_lon + half_dist_deg,
    ymin = center_lat - half_dist_deg, ymax = center_lat + half_dist_deg,
    crs = "EPSG:4326"
  )

  xy <- terra::xyFromCell(r, seq_len(terra::ncell(r)))
  dx <- xy[, "x"] - center_lon
  dy <- xy[, "y"] - center_lat

  # 2. 计算距离（度）
  dist_vec <- sqrt(dx^2 + dy^2)
  radius_deg <- window_size / 2
  top_radius_deg <- top_radius_m / 111320

  # 3. 生成 Slope
  slope_vec <- rep(slope_angle_deg, length(dist_vec))
  slope_vec[dist_vec > radius_deg] <- 0
  if (top_radius_deg > 0) {
    slope_vec[dist_vec <= top_radius_deg] <- 0
  }

  # 4. 生成 Aspect：正北 = 0，顺时针增加到 360（接近 360 的浮点误差归为 0）
  ccw_from_east_deg <- atan2(dy, dx) * 180 / pi
  aspect_vec <- (90 - ccw_from_east_deg) %% 360
  aspect_vec[abs(aspect_vec - 360) < 1e-9] <- 0
  aspect_vec[dist_vec > radius_deg] <- NA
  if (top_radius_deg > 0) {
    aspect_vec[dist_vec <= top_radius_deg] <- NA
  }

  # 5. 写入栅格
  r_slope <- r
  terra::values(r_slope) <- slope_vec

  r_aspect <- r
  terra::values(r_aspect) <- aspect_vec

  result <- c(r_slope, r_aspect)
  names(result) <- c("slope", "aspect")

  if (!is.null(output_file)) {
    terra::writeRaster(result, output_file, overwrite = TRUE)
  }
  return(result)
}
