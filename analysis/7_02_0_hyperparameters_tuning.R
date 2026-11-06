# ============================================================================
# HYPERPARAMETER TUNING — 只保存调参结果表，不保存任何模型
# ============================================================================

library(dplyr)
library(tidyr)
library(caret)
library(recipes)
library(arrow)
library(ranger)

source(here::here("R/config.R"))

if (hostname == "dash") n_cores <- 32 else n_cores <- 80
message("→ using ", n_cores, " workers\n")

rf_sample_data_tiles_dir <- file.path(veg_topo_extr_dir,"data/global_rf_30m_clim_1km/1_1_deg_sample_data")
rf_models_dir         <- file.path(veg_topo_extr_dir,"data/global_rf_30m_clim_1km/models")
valid_win_path        <- file.path(veg_topo_extr_dir, "data/global_rf_30m_clim_1km/global_valid_win_5km.tif")
rf_tiles_path         <- file.path(veg_topo_extr_dir, "data/global_rf_30m_clim_1km/global_rf_tiles.parquet")

tune_out_dir <- file.path(rf_models_dir, "tuning")
if (!dir.exists(tune_out_dir)) dir.create(tune_out_dir, recursive = TRUE)

# ---------------------------------------------------------------------------
# 1. 加载数据（只加载一次，三个任务共用）
# ---------------------------------------------------------------------------
dataset <- open_dataset(rf_sample_data_tiles_dir, format = "parquet")
combined_data <- dataset |> collect() |> tidyr::drop_na() |> filter(lon <= -48 & lon >= -78 & lat <= 10 & lat >= -20)
message("→ Loaded ", nrow(combined_data), " samples")

# ---------------------------------------------------------------------------
# 2. 定义调参网格
# ---------------------------------------------------------------------------
# 注意：mtry 上限由特征数决定，这里统一给一个范围，train() 会自动裁剪
TUNE_GRID <- expand.grid(
  mtry          = c(2, 3, 4, 5),
  min.node.size = c(5, 10, 20, 50),
  splitrule     = "variance",
  stringsAsFactors = FALSE
)

# 调参阶段用较少树以节省时间；最终训练用 500
TUNE_NUM_TREES   <- 200
TUNE_SAMPLE_FRAC <- 0.8

# 固定 CV 折——三个任务共享，保证可比
set.seed(1982)
CV_FOLDS <- createFolds(combined_data$vegh, k = 5, returnTrain = FALSE)

# ---------------------------------------------------------------------------
# 3. 调参函数：返回小 data.frame，不返回模型
# ---------------------------------------------------------------------------
tune_one <- function(formula, data, task_name, grid) {

  message("\n", strrep("=", 50))
  message("Tuning: ", task_name)
  message(strrep("=", 50))

  pp <- recipe(formula, data = data) |>
    step_center(all_numeric(), -all_outcomes()) |>
    step_scale(all_numeric(), -all_outcomes())

  ctrl <- trainControl(
    method          = "cv",
    index           = lapply(CV_FOLDS, function(test_idx) setdiff(seq_len(nrow(data)), test_idx)),
    savePredictions = "none",   # ★ 关键：不保存每折预测，省内存
    verboseIter     = FALSE,
    allowParallel   = FALSE
  )

  start <- Sys.time()
  fit <- train(
    pp, data = data,
    method     = "ranger",
    trControl  = ctrl,
    tuneGrid   = grid,
    metric     = "RMSE",
    num.trees  = TUNE_NUM_TREES,
    sample.fraction = TUNE_SAMPLE_FRAC,
    replace    = FALSE,
    importance = "none",        # ★ 调参阶段不算 importance，快很多
    num.threads = n_cores,
    seed       = 1982
  )
  elapsed <- as.numeric(difftime(Sys.time(), start, units = "mins"))

  res <- fit$results |>
    mutate(task = task_name,
           elapsed_min = elapsed) |>
    select(task, mtry, min.node.size, RMSE, Rsquared, elapsed_min) |>
    arrange(RMSE)

  message(sprintf("  best: mtry=%d, min.node.size=%d, RMSE=%.4f",
                  res$mtry[1], res$min.node.size[1], res$RMSE[1]))

  # 立即释放模型
  rm(fit); gc()
  res
}

# ---------------------------------------------------------------------------
# 4. 三个子集分别调参
# ---------------------------------------------------------------------------
res_full <- tune_one(vegh ~ mat + map + srad + twi + rin + elv,
                     combined_data, "full", TUNE_GRID)

res_clim <- tune_one(vegh ~ mat + map + srad,
                     combined_data, "climate", TUNE_GRID)

res_topo <- tune_one(vegh ~ twi + rin + elv,
                     combined_data, "topo", TUNE_GRID)

# ---------------------------------------------------------------------------
# 5. 只保存小结果表
# ---------------------------------------------------------------------------
tuning_all <- bind_rows(res_full, res_clim, res_topo)
write.csv(tuning_all,
          file.path(tune_out_dir, "tuning_grid_results.csv"),
          row.names = FALSE)

best_params <- tuning_all |>
  group_by(task) |>
  slice_min(RMSE, n = 1) |>
  ungroup()
write.csv(best_params,
          file.path(tune_out_dir, "best_params.csv"),
          row.names = FALSE)

message("\n✅ Tuning done. Saved small CSVs only (no model objects).")
print(best_params)

# ============================================================================
# 6. 调参结果可视化（只基于 tuning_all 小表）
# ============================================================================

library(ggplot2)
library(patchwork)

tuning_all <- tuning_all |>
  mutate(
    task = factor(task, levels = c("full", "climate", "topo"),
                  labels = c("Full (Climate+Topo)", "Climate Only", "Topography Only")),
    mtry_lab = factor(mtry),
    mns_lab  = factor(min.node.size)
  )

# 绘图输出目录
fig_dir <- file.path(tune_out_dir, "figures")
if (!dir.exists(fig_dir)) dir.create(fig_dir, recursive = TRUE)

# ---------------------------------------------------------------------------
# 图 1：RMSE 热图（每任务一张，mtry × min.node.size）
# ---------------------------------------------------------------------------
p1 <- ggplot(tuning_all, aes(x = mns_lab, y = mtry_lab, fill = RMSE)) +
  geom_tile(color = "white") +
  geom_text(aes(label = sprintf("%.3f", RMSE)), size = 3) +
  facet_wrap(~task) +
  scale_fill_viridis_c(option = "plasma", direction = -1) +
  labs(
    title    = "Hyperparameter Tuning: CV RMSE",
    subtitle = sprintf("num.trees = %d (tuning stage), 5-fold CV", TUNE_NUM_TREES),
    x = "min.node.size", y = "mtry", fill = "CV RMSE"
  ) +
  theme_bw() +
  theme(legend.position = "right")

ggsave(file.path(fig_dir, "tune_rmse_heatmap.png"),
       p1, width = 13, height = 4.5, dpi = 300)

# ---------------------------------------------------------------------------
# 图 2：R² 热图（同上，换个指标看一致性）
# ---------------------------------------------------------------------------
p2 <- ggplot(tuning_all, aes(x = mns_lab, y = mtry_lab, fill = Rsquared)) +
  geom_tile(color = "white") +
  geom_text(aes(label = sprintf("%.3f", Rsquared)), size = 3) +
  facet_wrap(~task) +
  scale_fill_viridis_c(option = "mako", direction = 1) +
  labs(
    title    = "Hyperparameter Tuning: CV R²",
    subtitle = sprintf("num.trees = %d (tuning stage), 5-fold CV", TUNE_NUM_TREES),
    x = "min.node.size", y = "mtry", fill = "CV R²"
  ) +
  theme_bw() +
  theme(legend.position = "right")

ggsave(file.path(fig_dir, "tune_r2_heatmap.png"),
       p2, width = 13, height = 4.5, dpi = 300)

# ---------------------------------------------------------------------------
# 图 3：RMSE 随 min.node.size 的曲线（按 mtry 着色，facet=task）
# ---------------------------------------------------------------------------
p3 <- ggplot(tuning_all, aes(x = min.node.size, y = RMSE,
                             color = mtry_lab, group = mtry_lab)) +
  geom_line(size = 0.8) +
  geom_point(size = 2) +
  facet_wrap(~task, scales = "free_y") +
  scale_x_log10() +
  labs(
    title = "Effect of min.node.size on CV RMSE",
    subtitle = "lines = different mtry values",
    x = "min.node.size (log scale)", y = "CV RMSE", color = "mtry"
  ) +
  theme_bw()

ggsave(file.path(fig_dir, "tune_rmse_vs_minsize.png"),
       p3, width = 13, height = 4.5, dpi = 300)

# ---------------------------------------------------------------------------
# 图 4：RMSE 随 mtry 的曲线（按 min.node.size 着色，facet=task）
# ---------------------------------------------------------------------------
p4 <- ggplot(tuning_all, aes(x = mtry, y = RMSE,
                             color = mns_lab, group = mns_lab)) +
  geom_line(size = 0.8) +
  geom_point(size = 2) +
  facet_wrap(~task, scales = "free_y") +
  scale_x_continuous(breaks = unique(tuning_all$mtry)) +
  labs(
    title = "Effect of mtry on CV RMSE",
    subtitle = "lines = different min.node.size values",
    x = "mtry", y = "CV RMSE", color = "min.node.size"
  ) +
  theme_bw()

ggsave(file.path(fig_dir, "tune_rmse_vs_mtry.png"),
       p4, width = 13, height = 4.5, dpi = 300)

# ---------------------------------------------------------------------------
# 图 5：三个任务的 RMSE 对比（同一组参数在三个子集上的表现）
# ---------------------------------------------------------------------------
p5 <- ggplot(tuning_all, aes(x = mtry_lab, y = RMSE, fill = mns_lab)) +
  geom_col(position = "dodge", width = 0.75) +
  facet_wrap(~task, scales = "free_y") +
  labs(
    title = "CV RMSE across parameter grid (per subset)",
    x = "mtry", y = "CV RMSE", fill = "min.node.size"
  ) +
  theme_bw() +
  theme(legend.position = "bottom")

ggsave(file.path(fig_dir, "tune_rmse_by_grid.png"),
       p5, width = 13, height = 4.5, dpi = 300)

# ---------------------------------------------------------------------------
# 图 6（可选）：如果做了多次 num.trees / sample.fraction，可画并列对比
#   当前 tuning_all 只有一个 num.trees，先跳过；
#   若你后续扩展 TUNE_GRID 加入 num.trees，可直接用下面这段：
# ---------------------------------------------------------------------------
# if ("num.trees" %in% names(tuning_all)) {
#   p6 <- ggplot(tuning_all, aes(x = num.trees, y = RMSE,
#                                color = mns_lab, group = mns_lab)) +
#     geom_line() + geom_point() +
#     facet_grid(task ~ mtry_lab, scales = "free_y") +
#     scale_x_log10() + theme_bw()
#   ggsave(file.path(fig_dir, "tune_rmse_vs_ntrees.png"),
#          p6, width = 14, height = 7, dpi = 300)
# }

message("→ Saved ", length(list.files(fig_dir, "\\.png$")), " tuning figures to:\n  ", fig_dir)
