# Visualizations

Three plotting helpers that take a `Country`, a country name, or the frame the
plot is drawn from. All are exported at the package top level (and as
`ll.visualizations`):

```python
import lsms_library as ll

ll.population_pyramid('Uganda', wave='2013-14', ghost=False)        # weighted, unweighted outlined
ll.coordinate_map('Uganda', wave='2013-14', size='weight')           # clusters on a Leaflet basemap
ll.coordinate_map('Uganda', wave='2013-14', size='weight', interactive=False)   # static matplotlib
ll.lorenz_curve('Uganda', wave='2013-14')                            # food spending per person, Gini stated with its basis
ll.lorenz_curve('Uganda', wave=['2009-10', '2013-14', '2019-20'])      # one curve per wave, ordered ramp
```

`matplotlib` and `folium` are ordinary dependencies (since v0.11.0); the
interactive map (`interactive=True`, the default) renders inline in Jupyter or
saves as standalone HTML, and `interactive=False` draws a static matplotlib
scatter. The plotting helpers load `folium` for interactive maps and
`matplotlib` for static plots. Using CFEDemands can also load
`matplotlib.pyplot`.

::: lsms_library.visualizations
    options:
      members:
        - population_pyramid
        - coordinate_map
        - lorenz_curve
