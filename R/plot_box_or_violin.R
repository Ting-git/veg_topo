plot_boxplot <- function(data, xvar, yvar, xlab = NULL, show_legend = FALSE,
                         text_size = 7, xlim = NULL) {

  # ---- 去 NA：数值列和分类列都检查 ----
  data_clean <- data[!is.na(data[[xvar]]) & !is.na(data[[yvar]]), ]

  message(sprintf("Using %d rows (NA removed, outliers kept)", nrow(data_clean)))

  # ---- 分类水平 & 颜色 ----
  lv <- levels(factor(data_clean[[yvar]]))
  fill_colors <- setNames(
    c("#E78AC3", "#FC8D62", "#FFD92F", "#E5C494",
      "#B3B3B3", "#66C2A5", "#8DA0CB", "#A6D854")[seq_along(lv)],
    lv
  )

  # ---- 基础图：x = 数值, y = 分类, fill = 分类 ----
  p <- ggplot(data_clean,
              aes(x = .data[[xvar]], y = .data[[yvar]], fill = .data[[yvar]])) +
    stat_boxplot(geom = "errorbar", width = 0.3, linewidth = 0.25) +
    geom_boxplot(
      width = 0.5,
      linewidth = 0.2,
      outlier.shape = NA,
      coef = 1.5
    ) +
    { if (xvar == "cor") geom_vline(xintercept = 0, linetype = "dashed", color = "red") } +
    scale_fill_manual(values = fill_colors, name = "Group") +
    labs(title = NULL, x = xlab, y = "Group") +
    scale_y_discrete(
      drop = TRUE,
      expand = c(0, 0),
      labels = paste0("G", seq_along(lv))
    ) +
    theme_bw(base_size = text_size) +
    theme(
      legend.position = if (show_legend) "right" else "none",
      legend.text  = element_text(size = text_size),
      legend.title = element_text(size = text_size),
      axis.title   = element_text(size = text_size),
      axis.text    = element_text(size = text_size),
      plot.title   = element_blank()
    )

  # ---- x 轴范围控制 ----
  if (!is.null(xlim)) {
    if (!is.numeric(xlim) || length(xlim) != 2) {
      stop("xlim must be a numeric vector of length 2: c(lower, upper)")
    }
    if (xlim[1] >= xlim[2]) {
      stop("xlim[1] must be less than xlim[2]")
    }
    p <- p + coord_cartesian(xlim = xlim)
  }

  return(p)
}
