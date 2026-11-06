# ============================================================================
# VISUALIZATION: (a) THREE MODELS R² + VARIABLE IMPORTANCE
#                (b) VARIANCE PARTITIONING (PERCENTAGE)
# ============================================================================

library(dplyr)
library(ggplot2)
library(tidyr)
library(here)
library(khroma)
library(patchwork)
library(cowplot)

source(here::here("R/config.R"))

# ============================================================================
# 1. LOAD SAVED RESULTS
# ============================================================================
model_comparison    <- readRDS(file.path(rf_models_dir, "model_comparison_cv.rds"))
importance_combined <- readRDS(file.path(rf_models_dir, "importance_combined_cv.rds"))

importance_full    <- importance_combined %>% filter(Model == "Full")
importance_climate <- importance_combined %>% filter(Model == "Climate Only")
importance_topo    <- importance_combined %>% filter(Model == "Topography Only")

# ============================================================================
# 2. PREPARE DATA FOR PANEL (a)
# ============================================================================
importance_full_pct <- importance_full %>%
  mutate(Percentage = Importance / sum(Importance) * 100, Model = "Full Model") %>%
  arrange(desc(Percentage))
importance_climate_pct <- importance_climate %>%
  mutate(Percentage = Importance / sum(Importance) * 100, Model = "Climate Only") %>%
  arrange(desc(Percentage))
importance_topo_pct <- importance_topo %>%
  mutate(Percentage = Importance / sum(Importance) * 100, Model = "Topography Only") %>%
  arrange(desc(Percentage))

full_order <- importance_full_pct$Variable

importance_full_pct$Variable    <- factor(importance_full_pct$Variable,    levels = full_order)
importance_climate_pct$Variable <- factor(importance_climate_pct$Variable, levels = full_order)
importance_topo_pct$Variable    <- factor(importance_topo_pct$Variable,    levels = full_order)

all_importance <- bind_rows(importance_full_pct, importance_climate_pct, importance_topo_pct)

r2_values <- model_comparison %>%
  mutate(Model = case_when(
    Model == "Full"            ~ "Full Model",
    Model == "Climate Only"    ~ "Climate Only",
    Model == "Topography Only" ~ "Topography Only"
  )) %>%
  select(Model, R2 = CV_R2, RMSE = CV_RMSE)

all_importance <- all_importance %>%
  left_join(r2_values, by = "Model") %>%
  mutate(R2_contribution = (Percentage / 100) * R2)

model_order <- c("Topography Only", "Climate Only", "Full Model")
all_importance$Model <- factor(all_importance$Model, levels = model_order)
r2_values$Model      <- factor(r2_values$Model,      levels = model_order)

# ============================================================================
# 3. COLORS
# ============================================================================
batlow_colors <- color("batlow")(6)

variable_colors <- c(
  "map"  = batlow_colors[1],
  "mat"  = batlow_colors[2],
  "srad" = batlow_colors[3],
  "elv"  = batlow_colors[4],
  "rin"  = batlow_colors[5],
  "twi"  = batlow_colors[6]
)
variable_colors <- variable_colors[names(variable_colors) %in% levels(all_importance$Variable)]

text_size <- 7

# ============================================================================
# 4. PANEL (a) — HORIZONTAL STACKED BAR (your original plot)
# ============================================================================
p_horizontal <- ggplot(all_importance, aes(x = Model, y = R2_contribution, fill = Variable)) +
  geom_bar(stat = "identity", position = position_stack(reverse = TRUE),
           width = 0.6, color = "white", linewidth = 0.1) +
  geom_text(
    data = r2_values,
    aes(x = Model, y = R2 + 0.02,
        label = sprintf("R² = %.4f\nRMSE = %.2f m", R2, RMSE)),
    inherit.aes = FALSE, size = 2, color = "black", hjust = 0, lineheight = 0.9
  ) +
  scale_fill_manual(
    values = variable_colors, name = "",
    labels = c("map" = "MAP", "mat" = "MAT", "srad" = "SRAD",
               "elv" = "ELV", "rin" = "TRI", "twi" = "TWI"),
    breaks = full_order
  ) +
  coord_flip() +
  scale_x_discrete(labels = c("Full Model" = "F",
                              "Climate Only" = "C",
                              "Topography Only" = "T")) +
  labs(x = NULL, y = expression(R^2)) +
  theme_bw(base_size = text_size) +
  theme(
    plot.title = element_blank(),
    axis.text.y = element_text(size = text_size, face = "bold"),
    axis.text.x = element_text(size = text_size),
    axis.title.x = element_text(size = text_size),
    legend.position = "right",
    legend.direction = "vertical",
    legend.box = "vertical",
    legend.text = element_text(size = text_size),
    legend.title = element_text(size = text_size),
    legend.key.size = unit(0.1, "in"),
    legend.key.width = unit(0.1, "in"),
    legend.key.height = unit(0.22, "in"),
    legend.spacing = unit(0.1, "in"),
    legend.margin = margin(0, 0, 0, 0, "pt"),
    panel.grid.major = element_blank(),
    panel.grid.minor = element_blank(),
    plot.margin = margin(1, 1, 1, 1, "mm"),
    legend.background = element_blank(),
    plot.background = element_blank(),
    panel.background = element_blank()
  ) +
  scale_y_continuous(
    limits = c(0, max(r2_values$R2) * 1.30),
    expand = expansion(mult = c(0, 0.02))
  )

# ============================================================================
# 5. PANEL (b) — 饼图计算与绘制
# ============================================================================
r2_full <- r2_values$R2[r2_values$Model == "Full Model"]
r2_clim <- r2_values$R2[r2_values$Model == "Climate Only"]
r2_topo <- r2_values$R2[r2_values$Model == "Topography Only"]

vd <- tibble(
  Component = factor(
    c("Unique C", "Joint C + T", "Unique T", "Unexplained"),
    levels = c("Unique C", "Joint C + T", "Unique T", "Unexplained")
  ),
  Value = c(r2_full - r2_topo, r2_clim + r2_topo - r2_full, r2_full - r2_clim, 1 - r2_full)
) %>%
  mutate(Pct = Value / sum(Value) * 100, Label = sprintf("%.1f%%", Pct))

# 计算角度
vd_calc <- vd %>%
  mutate(
    val_rad = Value * 2 * pi,
    cum_val = cumsum(val_rad),
    start_ang = cum_val - val_rad - val_rad[1]/2,
    end_ang = cum_val - val_rad[1]/2
  )

# 生成多边形圆弧数据
make_arc <- function(start, end, r_in = 0.5, r_out = 1, n = 100) {
  angles <- seq(start, end, length.out = n)
  data.frame(
    x = c(r_in * sin(angles), rev(r_out * sin(angles))),
    y = c(r_in * cos(angles), rev(r_out * cos(angles))),
    group = rep(seq_along(start), each = 2 * n)
  )
}
poly_data <- purrr::map2_dfr(
  vd_calc$start_ang, vd_calc$end_ang,
  ~ make_arc(.x, .y, r_in = 0.5, r_out = 1) %>% mutate(group = .y)
) %>%
  mutate(Component = factor(rep(vd$Component, each = 200), levels = levels(vd$Component)))

# 标签位置：全部放在环内（r = 0.75）
vd_calc <- vd_calc %>%
  mutate(
    mid_ang = (start_ang + end_ang) / 2,
    r_label = 0.75,
    x = r_label * sin(mid_ang),
    y = r_label * cos(mid_ang)
  )

comp_colors <- c(
  "Unique C"    = "#1f78b4",
  "Joint C + T" = "#b2df8a",
  "Unique T"    = "#fb9a99",
  "Unexplained" = "#e0e0e0"
)

p_pie <- ggplot() +
  geom_polygon(data = poly_data, aes(x = x, y = y, fill = Component, group = group),
               color = "white", linewidth = 0.2) +

  # 所有标签都在环内，统一黑色
  geom_text(data = vd_calc,
            aes(x = x, y = y, label = Label),
            size = 2.0, fontface = "bold", color = "black") +

  # 中心文字
  annotate("text", x = 0, y = 0.1, label = "Variance\nPartitioning",
           size = 2, fontface = "bold", color = "grey30", lineheight = 0.9) +
  annotate("text", x = 0, y = -0.2, label = sprintf("R² = %.4f", r2_full),
           size = 2, color = "grey30") +

  scale_fill_manual(values = comp_colors) +

  # 极限裁剪，X轴到 1.25 刚好容纳外部文字
  coord_fixed(xlim = c(-1.25, 1.25), ylim = c(-1.25, 1.25), expand = FALSE) +
  theme_void() +
  theme(legend.position = "none", plot.margin = margin(0, 0, 0, 0))
# ============================================================================
# 6. 独立绘制图例面板 (严格对齐 a 图的图例大小)
# ============================================================================
p_legend <- ggplot() +
  annotate("rect", xmin = 0, xmax = 0.1, ymin = 0.66, ymax = 0.88,
           fill = comp_colors["Unique C"],    color = "white", linewidth = 0.2) +
  annotate("rect", xmin = 0, xmax = 0.1, ymin = 0.44, ymax = 0.66,
           fill = comp_colors["Joint C + T"], color = "white", linewidth = 0.2) +
  annotate("rect", xmin = 0, xmax = 0.1, ymin = 0.22, ymax = 0.44,
           fill = comp_colors["Unique T"],    color = "white", linewidth = 0.2) +
  annotate("rect", xmin = 0, xmax = 0.1, ymin = 0.00, ymax = 0.22,
           fill = comp_colors["Unexplained"], color = "white", linewidth = 0.2) +
  annotate("text", x = 0.18, y = c(0.77, 0.55, 0.33, 0.11),
           label = c("Unique C", "Joint C + T", "Unique T", "Unexplained"),
           hjust = 0, size = text_size * 0.35, color = "black") +
  coord_fixed(xlim = c(0, 1.2), ylim = c(-0.05, 0.93), expand = FALSE) +
  theme_void() +
  theme(plot.margin = margin(0, 0, 0, 0))

# ============================================================================
# 7. 组装：cowplot 强制分配宽度
# ============================================================================
# 右侧饼图与图例的宽度比，适当增加图例的占比以防文字被切
p_b <- plot_grid(p_pie, p_legend, ncol = 2, rel_widths = c(2, 0.8))

# 左侧大图与右侧组合的宽度比
p_final <- plot_grid(p_horizontal, p_b, ncol = 2, rel_widths = c(3.5, 2.8))

# 加 a) b) 标签
p_final <- ggdraw(p_final) +
  draw_plot_label(c("a)", "b)"),
                  x = c(-0.01, 0.55), y = c(1, 1),
                  size = text_size + 1, fontface = "bold")

ggsave(
  here::here("data/figures/7_02_model_r2_horizontal_with_importance_cv.png"),
  p_final, width = 6.3, height = 2.0, dpi = 300
)

cat("\n✅ Done! Saved to: data/figures/7_02_model_r2_horizontal_with_importance_cv.png\n")
